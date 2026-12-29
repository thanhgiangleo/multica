-- name: CreateTaskToken :one
-- Takes the workspace write fence (see LockWorkspaceForDelete).
INSERT INTO task_token (token_hash, task_id, agent_id, workspace_id, user_id, expires_at, id)
SELECT $1, $2, $3, $4, $5, $6, COALESCE(sqlc.narg('id')::uuid, gen_random_uuid())
WHERE EXISTS (SELECT 1 FROM workspace WHERE workspace.id = $4 FOR KEY SHARE)
RETURNING *;

-- name: GetTaskTokenByHash :one
-- A task admitted for a channel guest keeps its token only while that guest's
-- grant generation is active, whichever user the token is issued to (claims
-- issue it to the runtime owner). This fences tools in already-running tasks
-- after revocation or re-pairing, without relying on daemon cancellation.
-- A shadow user can only ever hold the token of its own guest task.
-- A token authenticates only while its task is live. Terminal task rows never
-- return to a live status (retries are new rows), so a token whose task is
-- completed, failed or cancelled is dead even when no path deleted it
-- (GitHub #11378). zbs: the guest fences below still apply on top.
-- originator_user_id, accountable_user_id and agent_owner_id are the other
-- people behind the run; authorization caps the token's authority at theirs.
SELECT t.*, q.originator_user_id, q.accountable_user_id, a.owner_id AS agent_owner_id
FROM task_token AS t
JOIN agent_task_queue AS q ON q.id = t.task_id
JOIN agent a ON a.id = t.agent_id
WHERE t.token_hash = $1 AND t.expires_at > now()
  AND q.status NOT IN ('completed', 'failed', 'cancelled')
  AND EXISTS (
    SELECT 1 FROM "user" AS u
    WHERE u.id = t.user_id
      AND (NOT u.zbs_is_shadow OR EXISTS (
        SELECT 1 FROM channel_task_delivery AS d
        WHERE d.task_id = t.task_id AND d.zbs_guest_shadow_user_id = u.id
      ))
  )
  AND (
    NOT EXISTS (
      SELECT 1 FROM channel_task_delivery AS d
      WHERE d.task_id = t.task_id
        AND (d.zbs_guest_shadow_user_id IS NOT NULL OR d.zbs_guest_grant_generation IS NOT NULL)
    )
    OR EXISTS (
      SELECT 1 FROM channel_task_delivery AS d
      JOIN zbs_telegram_guest_grant AS g ON g.installation_id = d.installation_id
        AND g.shadow_user_id = d.zbs_guest_shadow_user_id
        AND g.grant_generation = d.zbs_guest_grant_generation
      JOIN channel_installation AS i ON i.id = g.installation_id
      JOIN "user" AS u ON u.id = g.shadow_user_id
      WHERE d.task_id = t.task_id
        AND d.channel_type = 'telegram'
        AND g.revoked_at IS NULL
        AND i.status = 'active' AND i.channel_type = 'telegram'
        AND i.workspace_id = g.workspace_id AND i.agent_id = g.agent_id
        AND u.zbs_is_shadow
    )
    OR EXISTS (
      SELECT 1 FROM channel_task_delivery AS d
      JOIN zbs_zalo_guest_grant AS g ON g.installation_id = d.installation_id
        AND g.shadow_user_id = d.zbs_guest_shadow_user_id
        AND g.grant_generation = d.zbs_guest_grant_generation
      JOIN channel_installation AS i ON i.id = g.installation_id
      JOIN "user" AS u ON u.id = g.shadow_user_id
      WHERE d.task_id = t.task_id
        AND d.channel_type = 'zalo'
        AND g.revoked_at IS NULL
        AND i.status = 'active' AND i.channel_type = 'zalo'
        AND i.workspace_id = g.workspace_id AND i.agent_id = g.agent_id
        AND u.zbs_is_shadow
    )
  );

-- name: DeleteTaskTokensByTask :exec
DELETE FROM task_token WHERE task_id = $1;
