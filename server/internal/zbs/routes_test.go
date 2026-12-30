package zbs

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/multica-ai/multica/server/internal/handler"
)

func TestRegisterForkRoutes(t *testing.T) {
	r := chi.NewRouter()
	Register(r, New(&handler.Handler{}), nil)
	got := make(map[string]bool)
	if err := chi.Walk(r, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		got[method+" "+route] = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, route := range []string{
		"GET /zbs/vpn-monitor",
		"GET /zbs/workflows",
		"GET /zbs/workflows/{projectId}",
		"GET /zbs/issues/{issueId}/task-models",
		"PUT /zbs/workflows/{projectId}",
		"GET /telegram/installations/{installationId}/guest-invites",
		"POST /telegram/installations/{installationId}/guest-invites",
		"DELETE /telegram/installations/{installationId}/guest-invites/{inviteId}",
		"GET /telegram/installations/{installationId}/guests",
		"DELETE /telegram/installations/{installationId}/guests/{shadowUserId}",
		"GET /zalo/installations",
		"POST /zalo/install",
		"DELETE /zalo/installations/{installationId}",
		"GET /zalo/installations/{installationId}/guest-invites",
		"POST /zalo/installations/{installationId}/guest-invites",
		"DELETE /zalo/installations/{installationId}/guest-invites/{inviteId}",
		"GET /zalo/installations/{installationId}/guests",
		"DELETE /zalo/installations/{installationId}/guests/{shadowUserId}",
		"PUT /zalo/installations/{installationId}/share-link",
	} {
		if !got[route] {
			t.Errorf("missing fork route %s", route)
		}
	}
}

// Guest management routes must sit behind RequireHumanActor in the router, not
// only behind the handler backstop. A machine credential from a real member of
// the workspace passes the membership gate, so a 403 human-actor rejection here
// proves the router guard wraps each route.
func TestRegisterGuardsGuestRoutesWithHumanActor(t *testing.T) {
	if testZBSHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	r := chi.NewRouter()
	r.Route("/api/workspaces/{id}", func(r chi.Router) {
		Register(r, testZBSHandler, testHandler.Queries)
	})
	const id = "00000000-0000-0000-0000-000000000001"
	routes := []struct{ method, path string }{
		{http.MethodGet, "/zbs/vpn-monitor"},
		{http.MethodGet, "/telegram/installations/" + id + "/guest-invites"},
		{http.MethodPost, "/telegram/installations/" + id + "/guest-invites"},
		{http.MethodDelete, "/telegram/installations/" + id + "/guest-invites/" + id},
		{http.MethodGet, "/telegram/installations/" + id + "/guests"},
		{http.MethodDelete, "/telegram/installations/" + id + "/guests/" + id},
		{http.MethodGet, "/zalo/installations/" + id + "/guest-invites"},
		{http.MethodPost, "/zalo/installations/" + id + "/guest-invites"},
		{http.MethodDelete, "/zalo/installations/" + id + "/guest-invites/" + id},
		{http.MethodPut, "/zalo/installations/" + id + "/share-link"},
		{http.MethodGet, "/zalo/installations/" + id + "/guests"},
		{http.MethodDelete, "/zalo/installations/" + id + "/guests/" + id},
	}
	for _, route := range routes {
		for _, source := range []string{"task_token", "cloud_pat"} {
			t.Run(route.method+" "+route.path+"/"+source, func(t *testing.T) {
				req := httptest.NewRequest(route.method, "/api/workspaces/"+testWorkspaceID+route.path, nil)
				req.Header.Set("X-Actor-Source", source)
				req.Header.Set("X-User-ID", testUserID)
				req.Header.Set("X-Workspace-ID", testWorkspaceID)
				rec := httptest.NewRecorder()
				r.ServeHTTP(rec, req)
				if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "person signed in to Multica") {
					t.Fatalf("status=%d body=%s, want 403 human-actor rejection", rec.Code, rec.Body.String())
				}
			})
		}
	}
}
