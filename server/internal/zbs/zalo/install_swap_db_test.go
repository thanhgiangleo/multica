package zalo

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/util/secretbox"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestZaloBotSwapClearsOldBindingsButTokenRotationKeepsThem(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	fx := testutil.New(pool, "", "")
	workspaceID := fx.Insert(t, "workspace", testutil.Cols{
		"name": "Zalo bot swap", "slug": "zalo-swap-" + uuid.NewString(), "description": "",
	})
	runtimeID := fx.Insert(t, "agent_runtime", testutil.Cols{
		"workspace_id": workspaceID, "name": "Zalo swap runtime", "runtime_mode": "local", "provider": "multica_daemon",
	})
	agentID := fx.Insert(t, "agent", testutil.Cols{
		"workspace_id": workspaceID, "name": "Zalo swap agent", "runtime_mode": "local", "runtime_id": runtimeID,
	})
	q := db.New(pool)
	box, err := secretbox.New(make([]byte, secretbox.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewInstallService(q, pool, box, nil)
	if err != nil {
		t.Fatal(err)
	}
	install := func(botID, credential string) db.ChannelInstallation {
		t.Helper()
		row, err := svc.persistInstall(ctx, installPersist{
			wsID: parseTestUUID(t, workspaceID), agentID: parseTestUUID(t, agentID), installerID: parseTestUUID(t, uuid.NewString()),
			appIDKey: botID, configJSON: []byte(`{"app_id":"` + botID + `","bot_token_encrypted":"` + credential + `"}`),
		})
		if err != nil {
			t.Fatalf("install %s: %v", botID, err)
		}
		return row
	}
	first := install("zalo-test-"+uuid.NewString(), "first")
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM channel_installation WHERE id = $1`, first.ID)
	})
	userID := uuid.NewString()
	fx.Insert(t, "channel_user_binding", testutil.Cols{
		"workspace_id": workspaceID, "multica_user_id": userID, "installation_id": first.ID,
		"channel_type": "zalo", "channel_user_id": "old-bot-user", "config": testutil.Raw("'{}'::jsonb"),
	})
	readBinding := func() error {
		_, err := q.GetChannelUserBindingByUserID(ctx, db.GetChannelUserBindingByUserIDParams{
			InstallationID: first.ID, ChannelUserID: "old-bot-user",
		})
		return err
	}
	inbox := NewInbox(pool)
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM zbs_zalo_update_inbox WHERE installation_id = $1`, first.ID)
	})
	message := inboxTestMessage("accepted", "chat", installGeneration(first.Config))
	if err := inbox.Persist(ctx, first.ID, first.WorkspaceID, installGeneration(first.Config), message); err != nil {
		t.Fatalf("persist before rotation: %v", err)
	}
	// The inbox's shared generation fence remains held through routing. A
	// rotation cannot rewrite config or clear routes while this turn runs.
	fence, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fence.Rollback(context.Background()) }()
	current, err := NewInbox(pool).currentGeneration(ctx, fence, inboxClaim{
		workspaceID: first.WorkspaceID, installationID: first.ID, generation: installGeneration(first.Config),
	})
	if err != nil || !current {
		t.Fatalf("acquire current inbound generation fence: current=%v err=%v", current, err)
	}
	var blockerPID int32
	if err := fence.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&blockerPID); err != nil {
		t.Fatal(err)
	}
	type installResult struct {
		row db.ChannelInstallation
		err error
	}
	results := make(chan installResult, 1)
	go func() {
		row, err := svc.persistInstall(ctx, installPersist{
			wsID: first.WorkspaceID, agentID: first.AgentID, installerID: first.InstallerUserID,
			appIDKey:   DecodePublicConfig(first.Config).BotID,
			configJSON: []byte(`{"app_id":"` + DecodePublicConfig(first.Config).BotID + `","bot_token_encrypted":"rotated"}`),
		})
		results <- installResult{row, err}
	}()
	deadline := time.Now().Add(5 * time.Second)
	blocked := false
	for time.Now().Before(deadline) {
		if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))`, blockerPID).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
		if blocked {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !blocked {
		t.Fatal("reinstall was not blocked by inbound generation fence")
	}
	if err := fence.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var rotated db.ChannelInstallation
	select {
	case result := <-results:
		if result.err != nil {
			t.Fatal(result.err)
		}
		rotated = result.row
	case <-time.After(5 * time.Second):
		t.Fatal("rotation remained blocked after inbound fence released")
	}
	if rotated.ID != first.ID || readBinding() != nil {
		t.Fatal("same-bot credential rotation lost binding")
	}
	if installGeneration(rotated.Config) != installGeneration(first.Config) || installCredentialGeneration(rotated.Config) == installCredentialGeneration(first.Config) {
		t.Fatal("credential rotation must keep inbound epoch but fence old outbound credentials")
	}
	dispatched := false
	if did, err := inbox.ProcessNext(ctx, first.WorkspaceID, first.ID, func(_ context.Context, got channel.InboundMessage) error {
		dispatched = got.MessageID == message.MessageID
		return nil
	}); !did || err != nil || !dispatched {
		t.Fatalf("accepted update after rotation: did=%v err=%v dispatched=%v", did, err, dispatched)
	}
	// A same-bot reinstall after revoke keeps user bindings and history, but
	// never sends old queued task answers after reactivation.
	if _, err := pool.Exec(ctx, `INSERT INTO channel_task_delivery
		(task_id, binding_id, installation_id, channel_type, channel_chat_id, chat_type, route_revision)
		VALUES ($1, $2, $3, 'zalo', 'old-bot-user', 'p2p', 1)`,
		parseTestUUID(t, uuid.NewString()), parseTestUUID(t, uuid.NewString()), first.ID); err != nil {
		t.Fatalf("queue pre-revoke delivery: %v", err)
	}
	if err := svc.Revoke(ctx, first.ID, parseTestUUID(t, uuid.NewString())); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	reinstalled := install(DecodePublicConfig(first.Config).BotID, "reinstalled")
	if reinstalled.ID != first.ID || readBinding() != nil {
		t.Fatal("same-bot reinstall lost user binding")
	}
	if installGeneration(reinstalled.Config) == installGeneration(rotated.Config) {
		t.Fatal("same-bot reinstall after revoke reused inbound epoch")
	}
	var pending int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM channel_task_delivery WHERE installation_id = $1 AND channel_type = 'zalo'`, first.ID).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("pre-revoke task deliveries survived reinstall: %d", pending)
	}
	// A fresh grant and unredeemed invitation must remain live when the bot
	// changes under this installation, even though its bot-scoped routes go.
	inviteID := fx.Insert(t, "zbs_zalo_guest_invite", testutil.Cols{
		"id": uuid.NewString(), "workspace_id": workspaceID, "installation_id": first.ID, "agent_id": agentID,
		"code_hash": uuid.NewString(), "issued_by_user_id": uuid.NewString(), "alias": "Guest",
		"expires_at": testutil.Raw("now() + interval '1 hour'"),
	})
	fx.InsertNoID(t, "zbs_zalo_guest_grant", testutil.Cols{
		"installation_id": first.ID, "workspace_id": workspaceID, "agent_id": agentID,
		"zalo_user_id": "guest-" + uuid.NewString(), "shadow_user_id": uuid.NewString(),
		"alias": "Guest", "invite_id": inviteID,
	}, "installation_id = $1", first.ID)
	guestState := func(wantRevoked bool) {
		t.Helper()
		for _, table := range []string{"zbs_zalo_guest_invite", "zbs_zalo_guest_grant"} {
			var count int
			query := `SELECT count(*) FROM ` + table + ` WHERE installation_id = $1 AND (revoked_at IS NOT NULL) = $2`
			if err := pool.QueryRow(ctx, query, first.ID, wantRevoked).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 1 {
				t.Fatalf("%s rows with revoked=%v after bot change: %d, want 1", table, wantRevoked, count)
			}
		}
	}
	// A guest run is still queued. Its delivery row is the only record that the
	// run is a guest's, so the swap keeps it while member routes go.
	guestTask := parseTestUUID(t, uuid.NewString())
	for _, d := range []struct {
		task  pgtype.UUID
		guest bool
	}{{guestTask, true}, {parseTestUUID(t, uuid.NewString()), false}} {
		if _, err := pool.Exec(ctx, `INSERT INTO channel_task_delivery
			(task_id, binding_id, installation_id, channel_type, channel_chat_id, chat_type, route_revision,
			 zbs_guest_shadow_user_id, zbs_guest_grant_generation)
			VALUES ($1, $2, $3, 'zalo', 'old-bot-user', 'p2p', 1,
			 CASE WHEN $4 THEN gen_random_uuid() END, CASE WHEN $4 THEN 1 END)`,
			d.task, parseTestUUID(t, uuid.NewString()), first.ID, d.guest); err != nil {
			t.Fatalf("queue delivery before swap: %v", err)
		}
	}
	swapped := install("zalo-test-"+uuid.NewString(), "different")
	var kept int
	if err := pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE task_id = $2) * 10 + count(*)
		FROM channel_task_delivery WHERE installation_id = $1`, first.ID, guestTask).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if kept != 11 {
		t.Fatalf("deliveries after bot change = %d, want only the guest's (11)", kept)
	}
	if swapped.ID != first.ID || !errors.Is(readBinding(), pgx.ErrNoRows) {
		t.Fatal("new bot inherited old bot user binding")
	}
	guestState(false)
	if err := svc.Revoke(ctx, swapped.ID, parseTestUUID(t, uuid.NewString())); err != nil {
		t.Fatalf("revoke swapped installation: %v", err)
	}
	guestState(true)
}

// Concurrent swaps of ONE agent to two different new bots take different bot
// slot locks; only the per-agent lock serializes them. Without it both read
// the stale original config and the loser can skip clearing the old routes.
func TestZaloConcurrentBotSwapsAlwaysClearPreviousBotBindings(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	fx := testutil.New(pool, "", "")
	workspaceID := fx.Insert(t, "workspace", testutil.Cols{
		"name": "Zalo concurrent swap", "slug": "zalo-cswap-" + uuid.NewString(), "description": "",
	})
	runtimeID := fx.Insert(t, "agent_runtime", testutil.Cols{
		"workspace_id": workspaceID, "name": "Zalo cswap runtime", "runtime_mode": "local", "provider": "multica_daemon",
	})
	agentID := fx.Insert(t, "agent", testutil.Cols{
		"workspace_id": workspaceID, "name": "Zalo cswap agent", "runtime_mode": "local", "runtime_id": runtimeID,
	})
	q := db.New(pool)
	box, err := secretbox.New(make([]byte, secretbox.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewInstallService(q, pool, box, nil)
	if err != nil {
		t.Fatal(err)
	}
	install := func(botID string) (db.ChannelInstallation, error) {
		return svc.persistInstall(ctx, installPersist{
			wsID: parseTestUUID(t, workspaceID), agentID: parseTestUUID(t, agentID), installerID: parseTestUUID(t, uuid.NewString()),
			appIDKey: botID, configJSON: []byte(`{"app_id":"` + botID + `","bot_token_encrypted":"x"}`),
		})
	}
	first, err := install("zalo-test-" + uuid.NewString())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM channel_installation WHERE id = $1`, first.ID)
	})
	for round := 0; round < 10; round++ {
		bindingUser := "user-" + uuid.NewString()
		fx.Insert(t, "channel_user_binding", testutil.Cols{
			"workspace_id": workspaceID, "multica_user_id": uuid.NewString(), "installation_id": first.ID,
			"channel_type": "zalo", "channel_user_id": bindingUser, "config": testutil.Raw("'{}'::jsonb"),
		})
		errs := make(chan error, 2)
		for i := 0; i < 2; i++ {
			go func() {
				_, err := install("zalo-test-" + uuid.NewString())
				errs <- err
			}()
		}
		for i := 0; i < 2; i++ {
			if err := <-errs; err != nil {
				t.Fatalf("round %d: concurrent swap: %v", round, err)
			}
		}
		_, err := q.GetChannelUserBindingByUserID(ctx, db.GetChannelUserBindingByUserIDParams{
			InstallationID: first.ID, ChannelUserID: bindingUser,
		})
		if !errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("round %d: previous bot binding survived concurrent swaps: %v", round, err)
		}
	}
}

// A hook at the read checks that different-bot swaps of one agent cannot
// concurrently inspect stale installation state.
type installReadHook struct {
	dbInstallQueries
	beforeRead func()
}

func (q installReadHook) WithTx(tx pgx.Tx) installQueries {
	return installReadHook{dbInstallQueries{q.Queries.WithTx(tx)}, q.beforeRead}
}

func (q installReadHook) ListChannelInstallationsByWorkspace(ctx context.Context, arg db.ListChannelInstallationsByWorkspaceParams) ([]db.ChannelInstallation, error) {
	q.beforeRead()
	return q.dbInstallQueries.ListChannelInstallationsByWorkspace(ctx, arg)
}

func TestZaloAgentLockSerializesDifferentBotInstalls(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	fx := testutil.New(pool, "", "")
	workspaceID := fx.Insert(t, "workspace", testutil.Cols{"name": "Zalo lock test", "slug": "zalo-lock-" + uuid.NewString(), "description": ""})
	runtimeID := fx.Insert(t, "agent_runtime", testutil.Cols{"workspace_id": workspaceID, "name": "Zalo lock runtime", "runtime_mode": "local", "provider": "multica_daemon"})
	agentID := fx.Insert(t, "agent", testutil.Cols{"workspace_id": workspaceID, "name": "Zalo lock agent", "runtime_mode": "local", "runtime_id": runtimeID})
	wsUUID, agentUUID := parseTestUUID(t, workspaceID), parseTestUUID(t, agentID)
	box, err := secretbox.New(make([]byte, secretbox.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	svc, err := newInstallService(installReadHook{dbInstallQueries{db.New(pool)}, func() {
		entered <- struct{}{}
		<-release
	}}, pool, box, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM channel_installation WHERE workspace_id = $1`, wsUUID)
	})
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		botID := "zalo-test-" + uuid.NewString()
		installerID := parseTestUUID(t, uuid.NewString())
		go func() {
			_, err := svc.persistInstall(ctx, installPersist{
				wsID: wsUUID, agentID: agentUUID, installerID: installerID,
				appIDKey: botID, configJSON: []byte(`{"app_id":"` + botID + `"}`),
			})
			errs <- err
		}()
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("first install never reached installation read")
	}
	select {
	case <-entered:
		close(release)
		t.Fatal("two installs of one agent read installation concurrently")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	for i := 0; i < 2; i++ {
		select {
		case err := <-errs:
			if err != nil {
				t.Fatalf("install: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("install did not finish")
		}
	}
}

func parseTestUUID(t *testing.T, id string) pgtype.UUID {
	t.Helper()
	parsed, err := util.ParseUUID(id)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func TestZaloResolverRejectsPollerFromSupersededConfig(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	fx := testutil.New(pool, "", "")
	workspaceID := fx.Insert(t, "workspace", testutil.Cols{
		"name": "Zalo generation", "slug": "zalo-gen-" + uuid.NewString(), "description": "",
	})
	runtimeID := fx.Insert(t, "agent_runtime", testutil.Cols{
		"workspace_id": workspaceID, "name": "Zalo gen runtime", "runtime_mode": "local", "provider": "multica_daemon",
	})
	agentID := fx.Insert(t, "agent", testutil.Cols{
		"workspace_id": workspaceID, "name": "Zalo gen agent", "runtime_mode": "local", "runtime_id": runtimeID,
	})
	q := db.New(pool)
	box, err := secretbox.New(make([]byte, secretbox.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewInstallService(q, pool, box, nil)
	if err != nil {
		t.Fatal(err)
	}
	botID := "zalo-test-" + uuid.NewString()
	install := func(credential string) db.ChannelInstallation {
		t.Helper()
		row, err := svc.persistInstall(ctx, installPersist{
			wsID: parseTestUUID(t, workspaceID), agentID: parseTestUUID(t, agentID), installerID: parseTestUUID(t, uuid.NewString()),
			appIDKey: botID, configJSON: []byte(`{"app_id":"` + botID + `","bot_token_encrypted":"` + credential + `"}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	old := install("old")
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM channel_installation WHERE id = $1`, old.ID)
	})
	update := Update{EventName: "message.text.received", Message: Message{MessageID: "m1", Text: "hi", Chat: Chat{ID: "c1", ChatType: "PRIVATE"}, From: Sender{ID: "u1"}}}
	staleMsg, ok := inboundFromUpdateGen(update, botID, "bot", installGeneration(old.Config))
	if !ok {
		t.Fatal("fixture update was not normalized")
	}
	r := &installationResolver{q: q}
	if _, err := r.ResolveInstallation(ctx, staleMsg); err != nil {
		t.Fatalf("current generation must resolve: %v", err)
	}
	current := install("rotated")
	if _, err := r.ResolveInstallation(ctx, staleMsg); err != nil {
		t.Fatalf("same-bot live rotation lost fetched update: %v", err)
	}
	if err := svc.Revoke(ctx, current.ID, parseTestUUID(t, uuid.NewString())); err != nil {
		t.Fatal(err)
	}
	reinstalled := install("after revoke")
	if _, err := r.ResolveInstallation(ctx, staleMsg); !errors.Is(err, engine.ErrInstallationNotFound) {
		t.Fatalf("pre-revoke poller resolved after reinstall: %v", err)
	}
	freshMsg, _ := inboundFromUpdateGen(update, botID, "bot", installGeneration(reinstalled.Config))
	if _, err := r.ResolveInstallation(ctx, freshMsg); err != nil {
		t.Fatalf("new generation must resolve: %v", err)
	}
}
