package zalo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
)

func TestInboxStorageFailureDoesNotExposeDriverText(t *testing.T) {
	inbox := &Inbox{}
	err := inbox.storageFailure(errors.New("insert failed: secret customer text"))
	if !errors.Is(err, ErrInboxStorage) || err.Error() != ErrInboxStorage.Error() {
		t.Fatalf("storage error = %v", err)
	}
	if !errors.Is(inbox.storageFailure(context.Canceled), context.Canceled) || inbox.Metrics().StorageErrors != 2 {
		t.Fatal("cancellation or metrics lost")
	}
}

func TestInboxPersistRejectsUnsafeMessagesWithoutDatabase(t *testing.T) {
	inbox := NewInbox(nil)
	if err := inbox.Persist(context.Background(), pgtype.UUID{}, pgtype.UUID{}, "g", inboxTestMessage("1", "c", "g")); !errors.Is(err, ErrInboxInvalid) {
		t.Fatalf("Persist = %v", err)
	}
}

func inboxTestMessage(id, chat, generation string) channel.InboundMessage {
	raw, _ := json.Marshal(zaloRawEvent{BotID: "bot", EventType: "message.text.received", Generation: generation})
	return channel.InboundMessage{
		EventID: "message.text.received:" + chat + ":" + id, MessageID: chat + ":" + id,
		Source: channel.Source{ChannelType: TypeZalo, ChatID: chat, ChatType: channel.ChatTypeP2P, SenderID: "sender"},
		Type:   channel.MsgTypeText, Text: "hello " + id, CommandText: "hello " + id, Raw: raw,
	}
}

type inboxFixture struct {
	pool                        *pgxpool.Pool
	inbox                       *Inbox
	workspaceID, installationID pgtype.UUID
	generation                  string
}

func newInboxFixture(t *testing.T) inboxFixture {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect database: %v", err)
	}
	t.Cleanup(pool.Close)
	ws, inst := parseTestUUID(t, uuid.NewString()), parseTestUUID(t, uuid.NewString())
	config := []byte(`{"app_id":"inbox-` + uuid.NewString() + `","bot_token_encrypted":"x"}`)
	var stored []byte
	err = pool.QueryRow(ctx, `INSERT INTO channel_installation (id, workspace_id, agent_id, channel_type, config, installer_user_id)
		VALUES ($1, $2, $3, 'zalo', $4, $5) RETURNING config`, inst, ws, parseTestUUID(t, uuid.NewString()), config, parseTestUUID(t, uuid.NewString())).Scan(&stored)
	if err != nil {
		t.Fatalf("insert installation: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM zbs_zalo_update_inbox WHERE workspace_id = $1`, ws)
		_, _ = pool.Exec(context.Background(), `DELETE FROM channel_installation WHERE id = $1`, inst)
	})
	return inboxFixture{pool: pool, inbox: NewInbox(pool), workspaceID: ws, installationID: inst, generation: installGeneration(stored)}
}

func (f inboxFixture) persist(t *testing.T, id, chat string) {
	t.Helper()
	if err := f.inbox.Persist(context.Background(), f.installationID, f.workspaceID, f.generation, inboxTestMessage(id, chat, f.generation)); err != nil {
		t.Fatalf("persist %s: %v", id, err)
	}
}

func (f inboxFixture) status(t *testing.T, id, chat string) (status string, attempts int) {
	t.Helper()
	err := f.pool.QueryRow(context.Background(), `SELECT status, attempts FROM zbs_zalo_update_inbox
		WHERE workspace_id = $1 AND installation_id = $2 AND message_id = $3`, f.workspaceID, f.installationID, chat+":"+id).Scan(&status, &attempts)
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	return status, attempts
}

func (f inboxFixture) process(t *testing.T, handler channel.InboundHandler) (bool, error) {
	t.Helper()
	return f.inbox.ProcessNext(context.Background(), f.workspaceID, f.installationID, handler)
}

func TestInboxPersistsOnceAndReplaysInChatOrder(t *testing.T) {
	f := newInboxFixture(t)
	f.persist(t, "1", "chat-a")
	f.persist(t, "1", "chat-a")
	f.persist(t, "2", "chat-a")
	var seen []string
	for {
		did, err := f.process(t, func(_ context.Context, msg channel.InboundMessage) error {
			seen = append(seen, msg.MessageID)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if !did {
			break
		}
	}
	if len(seen) != 2 || seen[0] != "chat-a:1" || seen[1] != "chat-a:2" {
		t.Fatalf("seen = %v", seen)
	}
	f.persist(t, "1", "chat-a") // A post-delivery refetch remains idempotent.
	if status, _ := f.status(t, "1", "chat-a"); status != "delivered" || f.inbox.Metrics().Duplicate != 2 {
		t.Fatalf("status = %s metrics = %+v", status, f.inbox.Metrics())
	}
}

func TestInboxPersistsImageWithShortLivedPhotoURL(t *testing.T) {
	f := newInboxFixture(t)
	msg := inboxTestMessage("image", "chat", f.generation)
	msg.Type = channel.MsgTypeImage
	msg.Text = "[Image]"
	msg.Raw, _ = json.Marshal(zaloRawEvent{BotID: "bot", EventType: "message.image.received", Generation: f.generation, PhotoURL: "https://example.invalid/signed-photo"})
	if err := f.inbox.Persist(context.Background(), f.installationID, f.workspaceID, f.generation, msg); err != nil {
		t.Fatal(err)
	}
	if did, err := f.process(t, func(_ context.Context, got channel.InboundMessage) error {
		// The payload column is JSONB, which reorders object keys; consumers
		// only decode Raw, so compare the decoded envelope, not its bytes.
		var want, gotRaw zaloRawEvent
		if err := json.Unmarshal(msg.Raw, &want); err != nil {
			t.Fatalf("decode sent envelope: %v", err)
		}
		if err := json.Unmarshal(got.Raw, &gotRaw); err != nil {
			t.Fatalf("decode replayed envelope: %v", err)
		}
		if got.Type != channel.MsgTypeImage || got.Text != msg.Text || gotRaw != want {
			t.Fatalf("image envelope not preserved: %+v", got)
		}
		return nil
	}); !did || err != nil {
		t.Fatalf("process image = %v %v", did, err)
	}
}

func TestInboxRejectsStaleGenerationAndOtherWorkspace(t *testing.T) {
	f := newInboxFixture(t)
	msg := inboxTestMessage("1", "chat", "old")
	if err := f.inbox.Persist(context.Background(), f.installationID, f.workspaceID, "old", msg); !errors.Is(err, ErrInboxStale) {
		t.Fatalf("stale Persist = %v", err)
	}
	msg = inboxTestMessage("1", "chat", f.generation)
	if err := f.inbox.Persist(context.Background(), f.installationID, parseTestUUID(t, uuid.NewString()), f.generation, msg); !errors.Is(err, ErrInboxStale) {
		t.Fatalf("cross-workspace Persist = %v", err)
	}
}

func TestInboxRetryBlocksSameChatButNotOtherChats(t *testing.T) {
	f := newInboxFixture(t)
	f.persist(t, "1", "chat-a")
	f.persist(t, "2", "chat-a")
	f.persist(t, "3", "chat-b")
	if _, err := f.process(t, func(context.Context, channel.InboundMessage) error { return errors.New("private body") }); !errors.Is(err, ErrInboxDispatch) {
		t.Fatalf("failed dispatch = %v", err)
	}
	var seen string
	if did, err := f.process(t, func(_ context.Context, msg channel.InboundMessage) error { seen = msg.MessageID; return nil }); !did || err != nil {
		t.Fatalf("second process = %v %v", did, err)
	}
	if seen != "chat-b:3" {
		t.Fatalf("reordered chat-a or skipped chat-b: %s", seen)
	}
	if status, attempts := f.status(t, "1", "chat-a"); status != "pending" || attempts != 1 {
		t.Fatalf("retry row = %s/%d", status, attempts)
	}
}

func TestInboxReclaimsExpiredProcessingAfterRestart(t *testing.T) {
	f := newInboxFixture(t)
	f.persist(t, "1", "chat")
	_, err := f.pool.Exec(context.Background(), `UPDATE zbs_zalo_update_inbox SET status = 'processing', attempts = 1,
		owner_token = $2, lease_until = now() - interval '1 second' WHERE workspace_id = $1`, f.workspaceID, uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	if did, err := f.process(t, func(context.Context, channel.InboundMessage) error { calls++; return nil }); !did || err != nil || calls != 1 {
		t.Fatalf("reclaim = %v %v calls=%d", did, err, calls)
	}
	if status, attempts := f.status(t, "1", "chat"); status != "delivered" || attempts != 2 {
		t.Fatalf("reclaimed row = %s/%d", status, attempts)
	}
}

func TestInboxFailsExpiredFinalAttemptWithoutReplay(t *testing.T) {
	f := newInboxFixture(t)
	f.persist(t, "1", "chat")
	_, err := f.pool.Exec(context.Background(), `UPDATE zbs_zalo_update_inbox SET status = 'processing', attempts = $2,
		owner_token = $3, lease_until = now() - interval '1 second' WHERE workspace_id = $1`, f.workspaceID, inboxMaxAttempts, uuid.New())
	if err != nil {
		t.Fatal(err)
	}
	if did, err := f.process(t, func(context.Context, channel.InboundMessage) error { t.Fatal("replayed exhausted row"); return nil }); did || err != nil {
		t.Fatalf("expired final attempt = %v %v", did, err)
	}
	if status, attempts := f.status(t, "1", "chat"); status != "failed" || attempts != inboxMaxAttempts {
		t.Fatalf("row = %s/%d", status, attempts)
	}
}

func TestInboxMarksOldGenerationObsoleteWithoutDispatch(t *testing.T) {
	f := newInboxFixture(t)
	f.persist(t, "1", "chat")
	if _, err := f.pool.Exec(context.Background(), `UPDATE channel_installation SET config = config || '{"bot_token_encrypted":"rotated"}'::jsonb WHERE id = $1`, f.installationID); err != nil {
		t.Fatal(err)
	}
	if did, err := f.process(t, func(context.Context, channel.InboundMessage) error {
		t.Fatal("dispatched stale generation")
		return nil
	}); !did || err != nil {
		t.Fatalf("obsolete = %v %v", did, err)
	}
	if status, _ := f.status(t, "1", "chat"); status != "obsolete" {
		t.Fatalf("status = %s", status)
	}
}

func TestInboxRetainsExhaustedFailureAndBlocksChat(t *testing.T) {
	f := newInboxFixture(t)
	f.persist(t, "1", "chat")
	f.persist(t, "2", "chat")
	_, err := f.pool.Exec(context.Background(), `UPDATE zbs_zalo_update_inbox SET attempts = $2 WHERE workspace_id = $1 AND message_id = 'chat:1'`, f.workspaceID, inboxMaxAttempts-1)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.process(t, func(context.Context, channel.InboundMessage) error { return errors.New("boom") }); !errors.Is(err, ErrInboxDispatch) {
		t.Fatalf("exhausted = %v", err)
	}
	if status, _ := f.status(t, "1", "chat"); status != "failed" {
		t.Fatalf("status = %s", status)
	}
	if did, err := f.process(t, func(context.Context, channel.InboundMessage) error { t.Fatal("ran blocked later turn"); return nil }); did || err != nil {
		t.Fatalf("blocked = %v %v", did, err)
	}
}

func TestInboxBacklogRejectsNewButAcceptsDuplicate(t *testing.T) {
	f := newInboxFixture(t)
	f.persist(t, "seed", "chat")
	_, err := f.pool.Exec(context.Background(), `INSERT INTO zbs_zalo_update_inbox
		(workspace_id, installation_id, generation, message_id, event_id, chat_id, payload)
		SELECT $1, $2, $3, 'fill:' || n, 'fill:' || n, 'fill', '{}'::jsonb FROM generate_series(2, $4) n`,
		f.workspaceID, f.installationID, f.generation, inboxBacklogLimit)
	if err != nil {
		t.Fatal(err)
	}
	f.persist(t, "seed", "chat")
	err = f.inbox.Persist(context.Background(), f.installationID, f.workspaceID, f.generation, inboxTestMessage("new", "chat", f.generation))
	if !errors.Is(err, ErrInboxFull) {
		t.Fatalf("full Persist = %v", err)
	}
}

func TestInboxDueScopesSkipBlockedHeadsBeyondOnePage(t *testing.T) {
	f := newInboxFixture(t)
	f.persist(t, "eligible", "chat")
	ctx := context.Background()
	tag := uuid.New()
	blocked := make([]string, inboxScopeBatch+1)
	for n := range blocked {
		// Sort below the fixture's random workspace so a first-page query that
		// ignores blocked chat heads fills its whole page with them.
		blocked[n] = fmt.Sprintf("00000000-%02x%02x-4000-8000-%012x", tag[0], tag[1], n)
	}
	t.Cleanup(func() {
		_, _ = f.pool.Exec(context.Background(), `DELETE FROM zbs_zalo_update_inbox WHERE workspace_id::text = ANY($1::text[])`, blocked)
	})
	// Failed heads first, so every due pending row sits behind one.
	for _, status := range []string{"failed", "pending"} {
		_, err := f.pool.Exec(ctx, `INSERT INTO zbs_zalo_update_inbox
			(workspace_id, installation_id, generation, message_id, event_id, chat_id, payload, status)
			SELECT ws::uuid, ws::uuid, 'g', $2 || ':' || ws, $2 || ':' || ws, 'chat', '{}'::jsonb, $2
			FROM unnest($1::text[]) AS ws`, blocked, status)
		if err != nil {
			t.Fatalf("insert %s rows: %v", status, err)
		}
	}
	isBlocked := make(map[string]bool, len(blocked))
	for _, ws := range blocked {
		isBlocked[ws] = true
	}
	scopes, err := f.inbox.dueScopes(ctx, inboxScope{})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, s := range scopes {
		if isBlocked[uuid.UUID(s.workspaceID.Bytes).String()] {
			t.Fatalf("blocked scope selected: %v", uuid.UUID(s.workspaceID.Bytes))
		}
		found = found || (s.workspaceID == f.workspaceID && s.installationID == f.installationID)
	}
	if !found {
		t.Fatalf("eligible installation starved behind %d blocked scopes", len(blocked))
	}
}
