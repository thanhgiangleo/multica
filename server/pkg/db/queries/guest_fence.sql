-- name: GetGuestInstallationChannel :one
-- Installation identity, not untrusted caller input, chooses the grant table.
SELECT channel_type FROM channel_installation
WHERE id = @installation_id AND status = 'active'
  AND channel_type IN ('telegram', 'zalo');

-- name: ListCancellableGuestTaskIDs :many
-- Non-terminal runs admitted for a guest of one installation, for best-effort
-- cancellation after a grant (or the whole installation) is revoked. The
-- generation fence at claim, task token and outbound already suppresses their
-- output; this only stops wasted work. A NULL shadow_user_id selects every
-- guest of the installation; a NULL max_generation selects every generation.
-- The upper bound keeps a fast revoke -> re-pair from cancelling runs admitted
-- under the NEW generation. Workspace is checked on both the installation and
-- the task's agent so a foreign installation id can never reach a task.
SELECT t.id
FROM channel_task_delivery AS d
JOIN agent_task_queue AS t ON t.id = d.task_id
JOIN agent AS a ON a.id = t.agent_id
JOIN channel_installation AS i ON i.id = d.installation_id
WHERE d.installation_id = @installation_id
  AND i.workspace_id = @workspace_id
  AND a.workspace_id = @workspace_id
  AND d.zbs_guest_shadow_user_id IS NOT NULL
  AND (sqlc.narg('shadow_user_id')::uuid IS NULL OR d.zbs_guest_shadow_user_id = sqlc.narg('shadow_user_id')::uuid)
  AND (sqlc.narg('max_generation')::bigint IS NULL OR d.zbs_guest_grant_generation <= sqlc.narg('max_generation')::bigint)
  AND t.status IN ('queued', 'dispatched', 'running', 'waiting_local_directory', 'deferred')
ORDER BY t.created_at, t.id;
