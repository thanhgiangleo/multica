package service

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// The engine checks the agent invocation policy when a guest message arrives,
// but a run is enqueued after the debounce window. An agent switched to
// private (or to selected members) in between must not run the guest's input.
func TestPrepareGuestChatTaskEnqueueFollowsInvocationPolicy(t *testing.T) {
	pool := sharedTestPool(t)
	ctx := context.Background()
	workspaceID, userID, agentID, _ := seedAttributionFixture(t, pool)
	svc := &TaskService{Queries: db.New(pool), TxStarter: pool, Bus: events.New()}

	var installationID, shadowID string
	if err := pool.QueryRow(ctx, `
		INSERT INTO channel_installation (workspace_id, agent_id, channel_type, config, installer_user_id, status)
		VALUES ($1, $2, 'telegram', '{}'::jsonb, $3, 'active') RETURNING id`,
		workspaceID, agentID, userID).Scan(&installationID); err != nil {
		t.Fatalf("seed installation: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO "user" (name, email, zbs_is_shadow) VALUES ('Policy Guest', $1, true) RETURNING id`,
		"guest."+uuid.NewString()+"@channel.invalid").Scan(&shadowID); err != nil {
		t.Fatalf("seed shadow: %v", err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO zbs_telegram_guest_grant (installation_id, workspace_id, agent_id, telegram_user_id,
			shadow_user_id, alias, invite_id, grant_generation)
		VALUES ($1, $2, $3, 'tg-policy', $4, 'guest', gen_random_uuid(), 1)`,
		installationID, workspaceID, agentID, shadowID); err != nil {
		t.Fatalf("seed grant: %v", err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM zbs_telegram_guest_grant WHERE installation_id = $1`, installationID)
		_, _ = pool.Exec(c, `DELETE FROM channel_installation WHERE id = $1`, installationID)
		_, _ = pool.Exec(c, `DELETE FROM agent_invocation_target WHERE agent_id = $1`, agentID)
		_, _ = pool.Exec(c, `DELETE FROM "user" WHERE id = $1`, shadowID)
	})
	fence := GuestTaskFence{
		InstallationID: util.MustParseUUID(installationID),
		ShadowUserID:   util.MustParseUUID(shadowID),
		Generation:     1,
	}
	setPolicy := func(mode string, workspaceTarget bool) {
		t.Helper()
		if _, err := pool.Exec(ctx, `UPDATE agent SET permission_mode = $2 WHERE id = $1`, agentID, mode); err != nil {
			t.Fatalf("set permission mode: %v", err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM agent_invocation_target WHERE agent_id = $1`, agentID); err != nil {
			t.Fatalf("clear targets: %v", err)
		}
		if workspaceTarget {
			if _, err := pool.Exec(ctx, `
				INSERT INTO agent_invocation_target (agent_id, target_type, target_id)
				VALUES ($1, 'workspace', $2)`, agentID, workspaceID); err != nil {
				t.Fatalf("seed workspace target: %v", err)
			}
		}
	}

	setPolicy("public_to", true)
	if _, err := svc.PrepareGuestChatTaskEnqueue(ctx, util.MustParseUUID(agentID), fence); err != nil {
		t.Fatalf("shared agent refused guest run: %v", err)
	}
	setPolicy("private", false)
	if _, err := svc.PrepareGuestChatTaskEnqueue(ctx, util.MustParseUUID(agentID), fence); !errors.Is(err, ErrGuestAgentNotShared) {
		t.Fatalf("private agent prepare err = %v, want ErrGuestAgentNotShared", err)
	}
}
