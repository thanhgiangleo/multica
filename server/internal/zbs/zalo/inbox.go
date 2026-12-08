package zalo

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/util"
)

// A successful Persist is the local durability boundary. Zalo provides no
// acknowledgement cursor: a process crash after fetching but before Persist
// cannot be recovered. Router dispatch is at-least-once, not exactly-once.
const (
	inboxBacklogLimit = 10000 // Per installation; failures count until explicitly resolved.
	inboxMaxAttempts  = 8
	inboxLease        = 60 * time.Second
	inboxRetention    = 7 * 24 * time.Hour
	inboxScopeBatch   = 128
)

var (
	ErrInboxFull     = errors.New("zalo: inbound inbox full")
	ErrInboxStale    = errors.New("zalo: installation generation changed")
	ErrInboxInvalid  = errors.New("zalo: invalid inbound update")
	ErrInboxStorage  = errors.New("zalo: inbound inbox storage failed")
	ErrInboxDispatch = errors.New("zalo: inbound dispatch failed")
)

// InboxMetrics exposes counters without retaining message bodies or error text.
type InboxMetrics struct {
	Accepted, Duplicate, Delivered, Retried, Failed, Obsolete, StorageErrors uint64
}

type Inbox struct {
	pool                                                                     *pgxpool.Pool
	logger                                                                   *slog.Logger
	accepted, duplicate, delivered, retried, failed, obsolete, storageErrors atomic.Uint64
}

func NewInbox(pool *pgxpool.Pool) *Inbox {
	return &Inbox{pool: pool, logger: slog.Default()}
}

func (i *Inbox) Metrics() InboxMetrics {
	return InboxMetrics{
		Accepted: i.accepted.Load(), Duplicate: i.duplicate.Load(), Delivered: i.delivered.Load(),
		Retried: i.retried.Load(), Failed: i.failed.Load(), Obsolete: i.obsolete.Load(), StorageErrors: i.storageErrors.Load(),
	}
}

// Persist validates the workspace installation and the generation in one
// transaction before storing a normalized message. Duplicate fetches are
// idempotent even after delivery. No bot credentials are saved; image Raw
// may contain a short-lived signed photo URL and must never be logged.
func (i *Inbox) Persist(ctx context.Context, installationID, workspaceID pgtype.UUID, generation string, msg channel.InboundMessage) error {
	if i == nil || i.pool == nil || !installationID.Valid || !workspaceID.Valid || generation == "" ||
		msg.EventID == "" || msg.MessageID == "" || msg.Source.ChatID == "" || msg.Source.ChannelType != TypeZalo ||
		(msg.Type != channel.MsgTypeText && msg.Type != channel.MsgTypeImage) || msg.Text == "" || msg.Source.SenderID == "" || len(msg.Raw) > 16*1024 ||
		(msg.Source.ChatType != channel.ChatTypeP2P && msg.Source.ChatType != channel.ChatTypeGroup) ||
		(msg.Source.ChatType == channel.ChatTypeGroup && !msg.AddressedToBot) {
		return ErrInboxInvalid
	}
	// Raw is the adapter-produced envelope (bot id, event type, generation,
	// optional short-lived photo URL), not a full Zalo response or credential.
	var raw zaloRawEvent
	if err := json.Unmarshal(msg.Raw, &raw); err != nil || raw.Generation != generation || raw.BotID == "" {
		return ErrInboxInvalid
	}
	payload, err := json.Marshal(msg)
	if err != nil || len(payload) > 256*1024 {
		return ErrInboxInvalid
	}
	tx, err := i.pool.Begin(ctx)
	if err != nil {
		return i.storageFailure(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	var config []byte
	var status string
	// FOR UPDATE serializes installation swaps and concurrent writers' backlog
	// checks. Never accept under a revoked or superseded installation.
	err = tx.QueryRow(ctx, `SELECT config, status FROM channel_installation
		WHERE id = $1 AND workspace_id = $2 AND channel_type = 'zalo' FOR UPDATE`, installationID, workspaceID).Scan(&config, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrInboxStale
	}
	if err != nil {
		return i.storageFailure(err)
	}
	if status != "active" || installGeneration(config) != generation {
		return ErrInboxStale
	}

	// Check duplicate before capacity: a replay of an accepted update succeeds
	// even while the inbox is full. The installation lock serializes new rows.
	var existing bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM zbs_zalo_update_inbox
		WHERE installation_id = $1 AND generation = $2 AND message_id = $3)`, installationID, generation, msg.MessageID).Scan(&existing)
	if err != nil {
		return i.storageFailure(err)
	}
	if existing {
		i.duplicate.Add(1)
		return nil
	}
	var queued int
	err = tx.QueryRow(ctx, `SELECT count(*) FROM zbs_zalo_update_inbox
		WHERE installation_id = $1 AND status IN ('pending', 'processing', 'failed')`, installationID).Scan(&queued)
	if err != nil {
		return i.storageFailure(err)
	}
	if queued >= inboxBacklogLimit {
		return ErrInboxFull
	}
	_, err = tx.Exec(ctx, `INSERT INTO zbs_zalo_update_inbox
		(workspace_id, installation_id, generation, message_id, event_id, chat_id, payload)
		VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING`,
		workspaceID, installationID, generation, msg.MessageID, msg.EventID, msg.Source.ChatID, payload)
	if err != nil {
		return i.storageFailure(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return i.storageFailure(err)
	}
	i.accepted.Add(1)
	return nil
}

func (i *Inbox) storageFailure(err error) error {
	if i != nil {
		i.storageErrors.Add(1)
	}
	// Driver errors can contain SQL arguments (including message text); never
	// return or log them. Context cancellation remains recognizable.
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	return ErrInboxStorage
}

type inboxClaim struct {
	id                          int64
	workspaceID, installationID pgtype.UUID
	generation, chatID          string
	message                     channel.InboundMessage
	attempts                    int
	token                       uuid.UUID
}

// claim locks only the oldest nonterminal row in each chat. A failed row
// intentionally blocks later turns of that generation until an operator
// resolves it; a new install generation is independent.
func (i *Inbox) claim(ctx context.Context, workspaceID, installationID pgtype.UUID) (*inboxClaim, error) {
	// A crash during the final attempt is not permission for unlimited replays.
	// Retain the ambiguous row as a visible terminal failure, blocking its chat.
	tag, err := i.pool.Exec(ctx, `UPDATE zbs_zalo_update_inbox SET status = 'failed', owner_token = NULL,
		lease_until = NULL, updated_at = now() WHERE workspace_id = $1 AND installation_id = $2
		AND status = 'processing' AND lease_until < now() AND attempts >= $3`,
		workspaceID, installationID, inboxMaxAttempts)
	if err != nil {
		return nil, i.storageFailure(err)
	}
	if tag.RowsAffected() > 0 {
		i.failed.Add(uint64(tag.RowsAffected()))
	}
	var id int64
	var generation, chatID string
	var payload []byte
	var attempts int
	token := uuid.New()
	err = i.pool.QueryRow(ctx, `WITH candidate AS (
		SELECT row.id FROM zbs_zalo_update_inbox row
		WHERE row.workspace_id = $1 AND row.installation_id = $2
			AND (row.status = 'pending' AND row.next_attempt_at <= now()
				OR row.status = 'processing' AND row.lease_until < now())
			AND NOT EXISTS (
				SELECT 1 FROM zbs_zalo_update_inbox prior
				WHERE prior.workspace_id = row.workspace_id AND prior.installation_id = row.installation_id
					AND prior.generation = row.generation AND prior.chat_id = row.chat_id
					AND prior.id < row.id AND prior.status IN ('pending', 'processing', 'failed')
			)
		ORDER BY row.id LIMIT 1 FOR UPDATE SKIP LOCKED
	)
	UPDATE zbs_zalo_update_inbox row SET status = 'processing', attempts = row.attempts + 1,
		owner_token = $3, lease_until = now() + make_interval(secs => $4), updated_at = now()
	FROM candidate WHERE row.id = candidate.id
	RETURNING row.id, row.generation, row.chat_id, row.payload, row.attempts`,
		workspaceID, installationID, token, inboxLease.Seconds()).Scan(&id, &generation, &chatID, &payload, &attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, i.storageFailure(err)
	}
	var msg channel.InboundMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		// A corrupted row is retained as failed, not silently deleted.
		if markErr := i.finish(ctx, inboxClaim{id: id, workspaceID: workspaceID, installationID: installationID, token: token}, "failed", 0); markErr != nil {
			return nil, markErr
		}
		i.failed.Add(1)
		return nil, ErrInboxInvalid
	}
	return &inboxClaim{id: id, workspaceID: workspaceID, installationID: installationID, generation: generation, chatID: chatID, message: msg, attempts: attempts, token: token}, nil
}

func (i *Inbox) finish(ctx context.Context, c inboxClaim, status string, retryDelay time.Duration) error {
	if ctx.Err() != nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tag, err := i.pool.Exec(ctx, `UPDATE zbs_zalo_update_inbox
		SET status = $5, owner_token = NULL, lease_until = NULL,
			next_attempt_at = CASE WHEN $5 = 'pending' THEN now() + make_interval(secs => $6) ELSE next_attempt_at END,
			completed_at = CASE WHEN $5 IN ('delivered', 'obsolete') THEN now() ELSE completed_at END,
			updated_at = now()
		WHERE id = $1 AND workspace_id = $2 AND installation_id = $3 AND owner_token = $4 AND status = 'processing'`,
		c.id, c.workspaceID, c.installationID, c.token, status, retryDelay.Seconds())
	if err != nil {
		return i.storageFailure(err)
	}
	if tag.RowsAffected() != 1 {
		return ErrInboxStale
	}
	return nil
}

func (i *Inbox) currentGeneration(ctx context.Context, tx pgx.Tx, c inboxClaim) (bool, error) {
	// Keep workspace-before-installation lock order, matching workspace delete
	// and session creation. Holding only the installation while routing tries
	// to lock the workspace would deadlock against concurrent deletion.
	if _, err := tx.Exec(ctx, `SELECT id FROM workspace WHERE id = $1 FOR KEY SHARE`, c.workspaceID); err != nil {
		return false, i.storageFailure(err)
	}
	var config []byte
	var status string
	err := tx.QueryRow(ctx, `SELECT config, status FROM channel_installation
		WHERE id = $1 AND workspace_id = $2 AND channel_type = 'zalo' FOR SHARE`, c.installationID, c.workspaceID).Scan(&config, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, i.storageFailure(err)
	}
	return status == "active" && installGeneration(config) == c.generation, nil
}

// ProcessNext dispatches one claim in a workspace installation; it returns
// true when it handled a row. The advisory session lock stays held during
// routing, even if the DB lease expires, preserving order across workers.
func (i *Inbox) ProcessNext(ctx context.Context, workspaceID, installationID pgtype.UUID, handler channel.InboundHandler) (bool, error) {
	if i == nil || i.pool == nil || handler == nil || !workspaceID.Valid || !installationID.Valid {
		return false, ErrInboxInvalid
	}
	c, err := i.claim(ctx, workspaceID, installationID)
	if err != nil || c == nil {
		return false, err
	}
	conn, err := i.pool.Acquire(ctx)
	if err != nil {
		return true, i.storageFailure(err)
	}
	// Stable key includes generation so terminal failures from a bot swap
	// cannot block newly installed bot's unrelated conversation.
	key := util.UUIDToString(workspaceID) + ":" + util.UUIDToString(installationID) + ":" + c.generation + ":" + c.chatID
	var lockKey int64
	err = conn.QueryRow(ctx, `SELECT hashtextextended($1, 0)`, key).Scan(&lockKey)
	if err != nil {
		conn.Release()
		return true, i.storageFailure(err)
	}
	_, err = conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockKey)
	if err != nil {
		conn.Release()
		return true, i.storageFailure(err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		var unlocked bool
		if err := conn.QueryRow(unlockCtx, `SELECT pg_advisory_unlock($1)`, lockKey).Scan(&unlocked); err != nil || !unlocked {
			_ = conn.Hijack().Close(context.Background())
			return
		}
		conn.Release()
	}()
	// Another worker may have reclaimed the lease while we waited for the
	// chat lock. Never route using a superseded claim.
	var owned bool
	err = conn.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM zbs_zalo_update_inbox WHERE id = $1 AND
		workspace_id = $2 AND installation_id = $3 AND owner_token = $4 AND status = 'processing')`,
		c.id, c.workspaceID, c.installationID, c.token).Scan(&owned)
	if err != nil {
		return true, i.storageFailure(err)
	}
	if !owned {
		return true, nil
	}
	// Hold FOR SHARE on the installation through routing. A reinstall takes
	// FOR UPDATE before clearing routes and rewriting config, so it either
	// waits for this turn's session write and task enqueue to finish, or
	// commits first and this check sees the new generation.
	fence, err := conn.Begin(ctx)
	if err != nil {
		return true, i.storageFailure(err)
	}
	releaseFence := func() {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = fence.Rollback(rollbackCtx)
	}
	defer releaseFence()
	current, err := i.currentGeneration(ctx, fence, *c)
	if err != nil {
		return true, err
	}
	if !current {
		_ = fence.Rollback(ctx)
		if err := i.finish(ctx, *c, "obsolete", 0); err != nil {
			return true, err
		}
		i.obsolete.Add(1)
		return true, nil
	}
	// Heartbeat leases for slow routing while chat lock protects ordering.
	handlerCtx, cancel := context.WithCancel(ctx)
	beatDone := make(chan error, 1)
	go i.heartbeat(handlerCtx, *c, cancel, beatDone)
	dispatchErr := handler(handlerCtx, c.message)
	cancel()
	releaseFence()
	beatErr := <-beatDone
	if beatErr != nil {
		return true, beatErr
	}
	if ctx.Err() != nil {
		// Shutdown is not a delivery failure; make the row immediately replayable.
		_ = i.finish(ctx, *c, "pending", 0)
		return true, ctx.Err()
	}
	if dispatchErr == nil {
		if err := i.finish(ctx, *c, "delivered", 0); err != nil {
			return true, err
		}
		i.delivered.Add(1)
		return true, nil
	}
	if c.attempts >= inboxMaxAttempts {
		if err := i.finish(ctx, *c, "failed", 0); err != nil {
			return true, err
		}
		i.failed.Add(1)
		i.logger.ErrorContext(ctx, "zalo: inbound inbox reached retry limit", "attempts", c.attempts)
	} else {
		delay := time.Second * time.Duration(1<<min(c.attempts, 6))
		if err := i.finish(ctx, *c, "pending", delay); err != nil {
			return true, err
		}
		i.retried.Add(1)
		i.logger.WarnContext(ctx, "zalo: inbound inbox will retry", "attempts", c.attempts)
	}
	return true, ErrInboxDispatch
}

func (i *Inbox) heartbeat(ctx context.Context, c inboxClaim, cancel context.CancelFunc, done chan<- error) {
	ticker := time.NewTicker(inboxLease / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			done <- nil
			return
		case <-ticker.C:
			tag, err := i.pool.Exec(ctx, `UPDATE zbs_zalo_update_inbox SET lease_until = now() + make_interval(secs => $5)
				WHERE id = $1 AND workspace_id = $2 AND installation_id = $3 AND owner_token = $4 AND status = 'processing'`,
				c.id, c.workspaceID, c.installationID, c.token, inboxLease.Seconds())
			if err != nil {
				cancel()
				done <- i.storageFailure(err)
				return
			}
			if tag.RowsAffected() != 1 {
				cancel()
				done <- ErrInboxStale
				return
			}
		}
	}
}

// Run replays accepted updates, including rows left by a previous process.
// DB failures surface to the caller for reconnect/backoff; dispatch failures
// remain queued and do not stop unrelated chats.
func (i *Inbox) Run(ctx context.Context, handler channel.InboundHandler) error {
	if i == nil || i.pool == nil || handler == nil {
		return ErrInboxInvalid
	}
	var cursor inboxScope
	for ctx.Err() == nil {
		scopes, err := i.dueScopes(ctx, cursor)
		if err != nil {
			return err
		}
		if len(scopes) == inboxScopeBatch {
			cursor = scopes[len(scopes)-1]
		} else {
			cursor = inboxScope{}
		}
		progress := false
		for _, s := range scopes {
			did, err := i.ProcessNext(ctx, s.workspaceID, s.installationID, handler)
			if err != nil && !errors.Is(err, ErrInboxDispatch) && !errors.Is(err, ErrInboxStale) && !errors.Is(err, ErrInboxInvalid) {
				return err
			}
			progress = progress || did
		}
		// Terminal rows only; never purge queued, failed, or unacknowledged
		// updates. Limit deletion work to avoid starving ingestion.
		_, err = i.pool.Exec(ctx, `DELETE FROM zbs_zalo_update_inbox WHERE id IN (
			SELECT id FROM zbs_zalo_update_inbox WHERE status IN ('delivered', 'obsolete')
				AND completed_at < now() - make_interval(secs => $1) ORDER BY id LIMIT 128)`, inboxRetention.Seconds())
		if err != nil {
			return i.storageFailure(err)
		}
		// A full page continues straight to the next page; sleep only after
		// the last page made no progress.
		if !progress && !cursor.workspaceID.Valid && !sleepContext(ctx, 500*time.Millisecond) {
			break
		}
	}
	return nil
}

type inboxScope struct{ workspaceID, installationID pgtype.UUID }

// dueScopes returns installations whose oldest nonterminal row in some chat is
// claimable, mirroring claim's predicate. A chat blocked by an earlier
// pending, processing or failed row cannot fill the page and starve later
// installations. Pages resume after the cursor so many busy healthy scopes are
// round-robined instead of always serving the lowest keys.
func (i *Inbox) dueScopes(ctx context.Context, after inboxScope) ([]inboxScope, error) {
	rows, err := i.pool.Query(ctx, `SELECT DISTINCT row.workspace_id, row.installation_id
		FROM zbs_zalo_update_inbox row
		WHERE (row.status = 'pending' AND row.next_attempt_at <= now()
				OR row.status = 'processing' AND row.lease_until < now())
			AND ($1::uuid IS NULL OR (row.workspace_id, row.installation_id) > ($1::uuid, $2::uuid))
			AND NOT EXISTS (
				SELECT 1 FROM zbs_zalo_update_inbox prior
				WHERE prior.workspace_id = row.workspace_id AND prior.installation_id = row.installation_id
					AND prior.generation = row.generation AND prior.chat_id = row.chat_id
					AND prior.id < row.id AND prior.status IN ('pending', 'processing', 'failed')
			)
		ORDER BY row.workspace_id, row.installation_id LIMIT $3`,
		after.workspaceID, after.installationID, inboxScopeBatch)
	if err != nil {
		return nil, i.storageFailure(err)
	}
	defer rows.Close()
	var scopes []inboxScope
	for rows.Next() {
		var s inboxScope
		if err := rows.Scan(&s.workspaceID, &s.installationID); err != nil {
			return nil, i.storageFailure(err)
		}
		scopes = append(scopes, s)
	}
	if err := rows.Err(); err != nil {
		return nil, i.storageFailure(err)
	}
	return scopes, nil
}
