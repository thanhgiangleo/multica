package service

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// A guest must never run with the agent owner's Composio overlay. The first
// attempt is gated at enqueue, but retry, delegation and wakeup paths rebuild
// the overlay from the inherited originator, so the guard lives in the builder.
func TestBuildRuntimeMCPOverlaySkipsShadowOriginator(t *testing.T) {
	pool := sharedTestPool(t)
	ctx := context.Background()

	var shadowID, humanID string
	if err := pool.QueryRow(ctx, `
		INSERT INTO "user" (name, email, zbs_is_shadow)
		VALUES ('Overlay Guest', 'guest.overlay-test@channel.invalid', true)
		RETURNING id`).Scan(&shadowID); err != nil {
		t.Fatalf("seed shadow user: %v", err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO "user" (name, email)
		VALUES ('Overlay Human', 'overlay-human-test@multica.test')
		RETURNING id`).Scan(&humanID); err != nil {
		t.Fatalf("seed human user: %v", err)
	}
	t.Cleanup(func() {
		pool.Exec(context.Background(), `DELETE FROM "user" WHERE id IN ($1, $2)`, shadowID, humanID)
	})

	agent := db.Agent{ID: util.MustParseUUID("00000000-0000-0000-0000-0000000000a1")}
	cases := []struct {
		name      string
		user      string
		wantCalls int
	}{
		{"shadow originator gets no overlay", shadowID, 0},
		{"human originator keeps overlay", humanID, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			builder := &stubOverlayBuilder{resp: json.RawMessage(`{"mcpServers":{"composio":{"type":"http","url":"https://mcp.example/s"}}}`)}
			svc := &TaskService{
				Queries:      db.New(pool),
				Composio:     builder,
				FeatureFlags: composioMCPAppsTestFlags(true),
			}
			got, err := svc.buildRuntimeMCPOverlay(ctx, util.MustParseUUID(tc.user), agent)
			if err != nil {
				t.Fatalf("buildRuntimeMCPOverlay: %v", err)
			}
			if builder.calls != tc.wantCalls {
				t.Fatalf("BuildTaskOverlay calls = %d, want %d", builder.calls, tc.wantCalls)
			}
			if tc.wantCalls == 0 && len(got.Overlay) != 0 {
				t.Fatalf("shadow overlay = %s, want empty", got.Overlay)
			}
		})
	}
}
