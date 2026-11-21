package zbs

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util/secretbox"
	"github.com/multica-ai/multica/server/internal/zbs/zalo"
)

// TestGuestRoutesAuthorizationMatrix pins who reaches guest management through
// the mounted router: only the agent owner in the installation's workspace. A
// workspace admin who does not own the agent, a member of another workspace and
// a malformed installation id are each rejected before any guest data is read.
func TestGuestRoutesAuthorizationMatrix(t *testing.T) {
	if testZBSHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	box, err := secretbox.New(make([]byte, secretbox.KeySize))
	if err != nil {
		t.Fatalf("secretbox.New: %v", err)
	}
	telegramInstall, err := telegram.NewInstallService(testHandler.Queries, testPool, box, nil)
	if err != nil {
		t.Fatalf("telegram.NewInstallService: %v", err)
	}
	zaloInstall, err := zalo.NewInstallService(testHandler.Queries, testPool, box, nil)
	if err != nil {
		t.Fatalf("zalo.NewInstallService: %v", err)
	}
	prevTelegramInstall, prevTelegramGuests := testHandler.TelegramInstall, testHandler.TelegramGuests
	prevZaloInstall, prevZaloGuests := testHandler.ZaloInstall, testHandler.ZaloGuests
	testHandler.TelegramInstall, testHandler.TelegramGuests = telegramInstall, telegram.NewGuestService(testHandler.Queries, testPool)
	testHandler.ZaloInstall, testHandler.ZaloGuests = zaloInstall, zalo.NewGuestService(testHandler.Queries, testPool)
	t.Cleanup(func() {
		testHandler.TelegramInstall, testHandler.TelegramGuests = prevTelegramInstall, prevTelegramGuests
		testHandler.ZaloInstall, testHandler.ZaloGuests = prevZaloInstall, prevZaloGuests
	})

	r := chi.NewRouter()
	r.Route("/api/workspaces/{id}", func(r chi.Router) {
		Register(r, testZBSHandler, testHandler.Queries)
	})

	suffix := uuid.NewString()[:8]
	agentID := dbfx.Agent(t, "guest-matrix-agent-"+suffix, handlerTestRuntimeID(t))
	adminID := dbfx.User(t, "Guest matrix admin "+suffix, "guest-matrix-admin-"+suffix+"@multica.test")
	dbfx.Member(t, testWorkspaceID, adminID, "admin")
	otherWorkspaceID := dbfx.Workspace(t, "Guest matrix other "+suffix, "guest-matrix-other-"+suffix)
	dbfx.Member(t, otherWorkspaceID, testUserID, "owner")
	foreignWorkspaceID := dbfx.Workspace(t, "Guest matrix foreign "+suffix, "guest-matrix-foreign-"+suffix)

	for _, channel := range []string{"telegram", "zalo"} {
		t.Run(channel, func(t *testing.T) {
			installationID := dbfx.Insert(t, "channel_installation", testutil.Cols{
				"workspace_id":      testWorkspaceID,
				"agent_id":          agentID,
				"channel_type":      channel,
				"config":            testutil.Raw("'{}'::jsonb"),
				"installer_user_id": testUserID,
				"status":            "active",
			})
			call := func(workspaceID, userID, installation string) *httptest.ResponseRecorder {
				path := "/api/workspaces/" + workspaceID + "/" + channel + "/installations/" + installation + "/guest-invites"
				req := httptest.NewRequest(http.MethodGet, path, nil)
				req.Header.Set("X-User-ID", userID)
				rec := httptest.NewRecorder()
				r.ServeHTTP(rec, req)
				return rec
			}

			cases := []struct {
				name                     string
				workspaceID, userID, iid string
				wantStatus               int
				wantBody                 string
			}{
				{"agent owner is allowed", testWorkspaceID, testUserID, installationID, http.StatusOK, ""},
				{"workspace admin who does not own the agent", testWorkspaceID, adminID, installationID, http.StatusForbidden, "agent owner required"},
				{"installation from another workspace", otherWorkspaceID, testUserID, installationID, http.StatusNotFound, channel + " installation not found"},
				{"workspace the caller does not belong to", foreignWorkspaceID, testUserID, installationID, http.StatusNotFound, "workspace not found"},
				{"malformed installation id", testWorkspaceID, testUserID, "not-a-uuid", http.StatusBadRequest, "invalid installation id"},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					rec := call(tc.workspaceID, tc.userID, tc.iid)
					if rec.Code != tc.wantStatus || !strings.Contains(rec.Body.String(), tc.wantBody) {
						t.Fatalf("status=%d body=%s, want %d containing %q", rec.Code, rec.Body.String(), tc.wantStatus, tc.wantBody)
					}
				})
			}
		})
	}
}
