package telegram

import (
	"testing"

	"github.com/multica-ai/multica/server/internal/testutil"
)

// zbsFixtureAgent creates the agent an installation points at. The fork's guest
// gates load it on bind and sender resolution, so a random id is not enough.
func zbsFixtureAgent(t *testing.T, fx *testutil.Fixture, workspaceID, ownerID string) string {
	t.Helper()
	runtimeID := fx.Runtime(t, "telegram-fixture", testutil.Cols{"workspace_id": workspaceID, "owner_id": ownerID})
	return fx.Agent(t, "telegram-fixture", runtimeID, testutil.Cols{"workspace_id": workspaceID, "owner_id": ownerID})
}
