package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestGuestTaskCancelScopeParams(t *testing.T) {
	ws := util.MustParseUUID(uuid.NewString())
	inst := util.MustParseUUID(uuid.NewString())
	shadow := util.MustParseUUID(uuid.NewString())

	if _, err := (GuestTaskCancelScope{InstallationID: inst}).params(); err == nil {
		t.Fatal("missing workspace id accepted")
	}
	if _, err := (GuestTaskCancelScope{WorkspaceID: ws}).params(); err == nil {
		t.Fatal("missing installation id accepted")
	}

	all, err := GuestTaskCancelScope{WorkspaceID: ws, InstallationID: inst}.params()
	if err != nil {
		t.Fatal(err)
	}
	if all.ShadowUserID.Valid || all.MaxGeneration.Valid {
		t.Fatalf("installation-wide scope must leave shadow/generation NULL: %+v", all)
	}

	gen := int64(4)
	one, err := GuestTaskCancelScope{WorkspaceID: ws, InstallationID: inst, ShadowUserID: shadow, MaxGeneration: &gen}.params()
	if err != nil {
		t.Fatal(err)
	}
	if one.ShadowUserID != shadow || one.MaxGeneration != (pgtype.Int8{Int64: 4, Valid: true}) ||
		one.WorkspaceID != ws || one.InstallationID != inst {
		t.Fatalf("single-guest params = %+v", one)
	}
}

func TestIsGuestRevokeCancellation(t *testing.T) {
	reason := pgtype.Text{String: GuestAccessRevokedFailureReason, Valid: true}
	cases := []struct {
		name string
		task db.AgentTaskQueue
		want bool
	}{
		{"cancelled for revoke", db.AgentTaskQueue{Status: "cancelled", FailureReason: reason}, true},
		{"cancelled for another reason", db.AgentTaskQueue{Status: "cancelled", FailureReason: pgtype.Text{String: "other", Valid: true}}, false},
		{"cancelled by user", db.AgentTaskQueue{Status: "cancelled"}, false},
		{"completed meanwhile", db.AgentTaskQueue{Status: "completed"}, false},
	}
	for _, tc := range cases {
		if got := isGuestRevokeCancellation(tc.task); got != tc.want {
			t.Errorf("%s: got %t, want %t", tc.name, got, tc.want)
		}
	}
}

// TestCancelGuestTasks_InstallationWideAndWorkspaceScoped covers the
// installation-uninstall shape (every guest, every generation) and proves the
// workspace scope: the same installation id under a different workspace
// cancels nothing.
func TestCancelGuestTasks_InstallationWideAndWorkspaceScoped(t *testing.T) {
	pool := sharedTestPool(t)
	ctx := context.Background()
	workspaceID, userID, agentID, _ := seedAttributionFixture(t, pool)
	svc := &TaskService{Queries: db.New(pool), TxStarter: pool, Bus: events.New()}

	var installationID string
	if err := pool.QueryRow(ctx, `
		INSERT INTO channel_installation (workspace_id, agent_id, channel_type, config, installer_user_id, status)
		VALUES ($1, $2, 'telegram', '{}'::jsonb, $3, 'revoked') RETURNING id
	`, workspaceID, agentID, userID).Scan(&installationID); err != nil {
		t.Fatalf("seed installation: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM channel_installation WHERE id = $1`, installationID)
	})

	seed := func(status string, shadow *string, generation int64) string {
		t.Helper()
		var taskID string
		if err := pool.QueryRow(ctx, `
			INSERT INTO agent_task_queue (agent_id, runtime_id, status, priority)
			SELECT id, runtime_id, $2, 0 FROM agent WHERE id = $1 RETURNING id
		`, agentID, status).Scan(&taskID); err != nil {
			t.Fatalf("seed task: %v", err)
		}
		var gen *int64
		if shadow != nil {
			gen = &generation
		}
		if _, err := pool.Exec(ctx, `
			INSERT INTO channel_task_delivery (
				task_id, binding_id, installation_id, channel_type, channel_chat_id, chat_type,
				route_revision, zbs_guest_shadow_user_id, zbs_guest_grant_generation
			) VALUES ($1, $2, $3, 'telegram', 'chat', 'p2p', 1, $4, $5)
		`, taskID, uuid.NewString(), installationID, shadow, gen); err != nil {
			t.Fatalf("seed delivery: %v", err)
		}
		t.Cleanup(func() {
			_, _ = pool.Exec(context.Background(), `DELETE FROM channel_task_delivery WHERE task_id = $1`, taskID)
			_, _ = pool.Exec(context.Background(), `DELETE FROM agent_task_queue WHERE id = $1`, taskID)
		})
		return taskID
	}
	shadowA, shadowB := uuid.NewString(), uuid.NewString()
	guestA := seed("queued", &shadowA, 1)
	guestB := seed("deferred", &shadowB, 7)
	member := seed("queued", nil, 0)

	// Wrong workspace: nothing is selected.
	otherWorkspace := util.MustParseUUID(uuid.NewString())
	got, err := svc.CancelGuestTasks(ctx, GuestTaskCancelScope{
		WorkspaceID: otherWorkspace, InstallationID: util.MustParseUUID(installationID),
	})
	if err != nil || len(got) != 0 {
		t.Fatalf("foreign workspace cancelled %d rows, err %v", len(got), err)
	}

	scope := GuestTaskCancelScope{
		WorkspaceID: util.MustParseUUID(workspaceID), InstallationID: util.MustParseUUID(installationID),
	}
	got, err = svc.CancelGuestTasks(ctx, scope)
	if err != nil {
		t.Fatalf("CancelGuestTasks: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("cancelled %d rows, want 2", len(got))
	}
	for id, want := range map[string]string{guestA: "cancelled", guestB: "cancelled", member: "queued"} {
		var status string
		if err := pool.QueryRow(ctx, `SELECT status FROM agent_task_queue WHERE id = $1`, id).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if status != want {
			t.Errorf("task %s status = %s, want %s", id, status, want)
		}
	}

	// Idempotent: a repeat finds nothing left to cancel.
	got, err = svc.CancelGuestTasks(ctx, scope)
	if err != nil || len(got) != 0 {
		t.Fatalf("repeat cancelled %d rows, err %v", len(got), err)
	}
}
