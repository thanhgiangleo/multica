package handler

import (
	"net/http"
	"testing"

	"github.com/multica-ai/multica/server/internal/testutil"
)

// zbs: once a guest has written into a session, its creator may not read the
// app requests raised there; only the agent owner reads that conversation.
func TestAppRequestsOfAGuestSessionAreHiddenFromItsCreator(t *testing.T) {
	apps := newAppsFixture(t)
	f := seedChatTaskPrivacy(t)
	list := func(sessionID string) *testutil.Response {
		req := appsReqAs(t, testUserID, http.MethodGet, "/api/app-requests?chat_session_id="+sessionID, nil)
		return testutil.Call(t, apps.h.ListAppRequests, req)
	}
	plain := dbfx.ChatSession(t, f.agentID, testutil.Cols{"creator_id": testUserID})
	guest := dbfx.ChatSession(t, f.agentID, testutil.Cols{
		"creator_id": testUserID, "zbs_source_channel_type": "telegram", "zbs_has_guest_history": true,
	})
	list(plain).Want(http.StatusOK)
	list(guest).Want(http.StatusNotFound)
}
