-- =====================
-- Telegram guest shadow users
-- =====================
-- Guests are non-login shadow users paired to one Telegram installation by an
-- owner-issued, single-use invite. Only the SHA-256 of the invite code is ever
-- stored. Every query is scoped by installation (and workspace/agent where the
-- caller holds them) so a code or grant can never cross bots.

-- name: CreateShadowUser :one
-- Inserts a non-login identity. The synthetic email is unroutable
-- (.invalid TLD, RFC 2606) and unique per UUID; zbs_is_shadow is the
-- authoritative signal every auth path checks, never the email shape.
INSERT INTO "user" (id, name, email, zbs_is_shadow)
VALUES (@id, @name, 'guest.' || (@id::uuid)::text || '@channel.invalid', true)
RETURNING *;

-- name: GetShadowUser :one
SELECT * FROM "user" WHERE id = $1 AND zbs_is_shadow = true;

-- name: RenameShadowUser :exec
UPDATE "user" SET name = @name, updated_at = now()
WHERE id = @id AND zbs_is_shadow = true;

-- name: CreateTelegramGuestInvite :one
INSERT INTO zbs_telegram_guest_invite (
    id, workspace_id, installation_id, agent_id, code_hash, issued_by_user_id, alias, expires_at
) VALUES (
    @id, @workspace_id, @installation_id, @agent_id, @code_hash, @issued_by_user_id, @alias,
    -- created_at is the transaction-start now(); clamp so the 24h CHECK holds
    -- even though the caller computed expiry slightly later.
    LEAST(@expires_at::timestamptz, now() + interval '24 hours')
)
RETURNING *;

-- name: LockTelegramGuestInviteByCode :one
-- Redemption step 1: lock the invite row so two concurrent redemptions of the
-- same code serialize; the loser then sees consumed_at set.
SELECT * FROM zbs_telegram_guest_invite
WHERE installation_id = @installation_id AND code_hash = @code_hash
FOR UPDATE;

-- name: ConsumeTelegramGuestInvite :one
UPDATE zbs_telegram_guest_invite SET consumed_at = now()
WHERE id = @id AND installation_id = @installation_id AND code_hash = @code_hash
  AND consumed_at IS NULL AND revoked_at IS NULL AND expires_at > now()
RETURNING *;

-- name: ListTelegramGuestInvites :many
SELECT * FROM zbs_telegram_guest_invite
WHERE installation_id = @installation_id AND workspace_id = @workspace_id
ORDER BY created_at DESC
LIMIT 200;

-- name: RevokeTelegramGuestInvite :one
-- Idempotent: an already consumed or revoked invite is returned unchanged.
UPDATE zbs_telegram_guest_invite SET
    revoked_at = COALESCE(revoked_at, now()),
    revoked_by_user_id = COALESCE(revoked_by_user_id, @revoked_by_user_id)
WHERE id = @id AND installation_id = @installation_id AND workspace_id = @workspace_id
RETURNING *;

-- name: RevokeOpenTelegramGuestInvitesForInstallation :exec
UPDATE zbs_telegram_guest_invite SET revoked_at = now(), revoked_by_user_id = @revoked_by_user_id
WHERE installation_id = @installation_id AND consumed_at IS NULL AND revoked_at IS NULL;

-- name: RevokeOpenTelegramGuestInvitesIssuedBy :exec
-- Issuer left the workspace: their unredeemed codes die with their access.
UPDATE zbs_telegram_guest_invite SET revoked_at = now(), revoked_by_user_id = @issued_by_user_id
WHERE workspace_id = @workspace_id AND issued_by_user_id = @issued_by_user_id
  AND consumed_at IS NULL AND revoked_at IS NULL;

-- name: LockTelegramGuestGrant :one
SELECT * FROM zbs_telegram_guest_grant
WHERE installation_id = @installation_id AND telegram_user_id = @telegram_user_id
FOR UPDATE;

-- name: GetTelegramGuestGrant :one
SELECT * FROM zbs_telegram_guest_grant
WHERE installation_id = @installation_id AND telegram_user_id = @telegram_user_id;

-- name: GetTelegramGuestGrantByShadowUser :one
SELECT * FROM zbs_telegram_guest_grant
WHERE installation_id = @installation_id AND shadow_user_id = @shadow_user_id;

-- name: UpsertTelegramGuestGrant :one
-- Creates the grant, or reactivates a revoked one for the same Telegram user
-- under a NEW generation. The shadow UUID is never replaced, so history stays
-- with one identity; the generation bump fences every run admitted under the
-- old grant. An active grant is left untouched (WHERE on the conflict arm), so
-- callers must check for an existing active grant first and treat zero rows
-- as "already paired".
INSERT INTO zbs_telegram_guest_grant (
    installation_id, workspace_id, agent_id, telegram_user_id, shadow_user_id,
    alias, telegram_display_name, invite_id
) VALUES (
    @installation_id, @workspace_id, @agent_id, @telegram_user_id, @shadow_user_id,
    @alias, @telegram_display_name, @invite_id
)
ON CONFLICT (installation_id, telegram_user_id) DO UPDATE SET
    workspace_id = EXCLUDED.workspace_id,
    agent_id = EXCLUDED.agent_id,
    alias = EXCLUDED.alias,
    telegram_display_name = EXCLUDED.telegram_display_name,
    invite_id = EXCLUDED.invite_id,
    grant_generation = zbs_telegram_guest_grant.grant_generation + 1,
    granted_at = now(),
    revoked_at = NULL,
    revoked_by_user_id = NULL
WHERE zbs_telegram_guest_grant.revoked_at IS NOT NULL
RETURNING *;

-- name: ListTelegramGuestGrants :many
SELECT * FROM zbs_telegram_guest_grant
WHERE installation_id = @installation_id AND workspace_id = @workspace_id
ORDER BY granted_at DESC
LIMIT 500;

-- name: RevokeTelegramGuestGrant :one
-- Tombstone, never delete. Idempotent on an already revoked grant.
UPDATE zbs_telegram_guest_grant SET
    revoked_at = COALESCE(revoked_at, now()),
    revoked_by_user_id = COALESCE(revoked_by_user_id, @revoked_by_user_id)
WHERE installation_id = @installation_id AND workspace_id = @workspace_id
  AND shadow_user_id = @shadow_user_id
RETURNING *;

-- name: RevokeOwnedAgentTelegramGuestGrants :many
-- The agent owner left the workspace: nobody remains who may manage or read
-- these guests' sessions, so every active grant on the agents they own is
-- tombstoned. Returns what was revoked so the caller can stop guest runs.
UPDATE zbs_telegram_guest_grant AS g SET revoked_at = now(), revoked_by_user_id = @revoked_by_user_id
FROM agent AS a
WHERE a.id = g.agent_id AND a.workspace_id = @workspace_id
  AND g.workspace_id = @workspace_id AND a.owner_id = @owner_id
  AND g.revoked_at IS NULL
RETURNING g.installation_id, g.shadow_user_id, g.grant_generation;

-- name: RevokeOwnedAgentOpenTelegramGuestInvites :exec
-- Same owner departure: unredeemed codes for those agents stop working too,
-- whoever issued them.
UPDATE zbs_telegram_guest_invite AS i SET revoked_at = now(), revoked_by_user_id = @revoked_by_user_id
FROM agent AS a
WHERE a.id = i.agent_id AND a.workspace_id = @workspace_id
  AND i.workspace_id = @workspace_id AND a.owner_id = @owner_id
  AND i.consumed_at IS NULL AND i.revoked_at IS NULL;

-- name: RevokeTelegramGuestGrantsForInstallation :exec
UPDATE zbs_telegram_guest_grant SET revoked_at = now(), revoked_by_user_id = @revoked_by_user_id
WHERE installation_id = @installation_id AND revoked_at IS NULL;

-- name: CheckTelegramGuestGrant :one
-- The fence used at enqueue, claim, retry and delivery. True only when the
-- grant is active, still at the admitted generation, the installation is
-- active and still bound to the grant's workspace/agent, and the user row is
-- a real shadow. Any missing row yields false (fail closed).
SELECT EXISTS (
    SELECT 1
    FROM zbs_telegram_guest_grant AS g
    JOIN channel_installation AS i ON i.id = g.installation_id
    JOIN "user" AS u ON u.id = g.shadow_user_id
    WHERE g.installation_id = @installation_id
      AND g.shadow_user_id = @shadow_user_id
      AND g.grant_generation = @grant_generation
      AND g.revoked_at IS NULL
      AND i.status = 'active'
      AND i.channel_type = 'telegram'
      AND i.workspace_id = g.workspace_id
      AND i.agent_id = g.agent_id
      AND u.zbs_is_shadow = true
)::boolean AS active;

-- name: LockTelegramGuestGrantForFence :one
-- Same predicate as CheckTelegramGuestGrant but row-locks the grant, so a
-- concurrent revoke serializes behind the enqueue transaction that checked it.
SELECT g.grant_generation
FROM zbs_telegram_guest_grant AS g
JOIN channel_installation AS i ON i.id = g.installation_id
JOIN "user" AS u ON u.id = g.shadow_user_id
WHERE g.installation_id = @installation_id
  AND g.shadow_user_id = @shadow_user_id
  AND g.revoked_at IS NULL
  AND i.status = 'active'
  AND i.channel_type = 'telegram'
  AND i.workspace_id = g.workspace_id
  AND i.agent_id = g.agent_id
  AND u.zbs_is_shadow = true
FOR UPDATE OF g;

-- name: SetChannelTaskDeliveryGuestFence :exec
UPDATE channel_task_delivery SET
    zbs_guest_shadow_user_id = @guest_shadow_user_id,
    zbs_guest_grant_generation = @guest_grant_generation
WHERE task_id = @task_id;

-- name: DeleteTelegramGuestInvitesForWorkspace :exec
-- Workspace deletion only. Shadow users are intentionally kept.
DELETE FROM zbs_telegram_guest_invite WHERE workspace_id = $1;

-- name: DeleteTelegramGuestGrantsForWorkspace :exec
-- Workspace deletion only. Shadow users are intentionally kept.
DELETE FROM zbs_telegram_guest_grant WHERE workspace_id = $1;

-- name: CountTelegramGuestAttempt :one
INSERT INTO zbs_telegram_guest_attempt (scope_hash, window_start, attempts)
VALUES (@scope_hash, @window_start, 1)
ON CONFLICT (scope_hash, window_start) DO UPDATE SET attempts = zbs_telegram_guest_attempt.attempts + 1
RETURNING attempts;

-- name: DeleteExpiredTelegramGuestAttempts :execrows
-- Opportunistic pruning of closed rate-limit windows. Bounded per call so a
-- backlog never turns one pairing attempt into a long-running delete. There is
-- no window_start index; the table only holds recent windows once pruned.
DELETE FROM zbs_telegram_guest_attempt
WHERE ctid IN (
    SELECT ctid FROM zbs_telegram_guest_attempt
    WHERE window_start < @before::timestamptz
    LIMIT 1000
);
