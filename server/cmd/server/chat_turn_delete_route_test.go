package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/multica-ai/multica/server/internal/analytics"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/realtime"
)

// The delete-turn handler is only reachable through the workspace chat route
// tree. A mounted-less handler answers 404, which a client cannot tell apart
// from a wrong URL, and the handler's own tests call it directly, so they stay
// green while the feature is unreachable. Assert the mount, and that the route
// is refused by auth rather than by routing.
func TestDeleteChatTurnRouteIsMounted(t *testing.T) {
	if testPool == nil {
		t.Skip("database not available")
	}
	router, _ := NewRouterWithOptions(testPool, realtime.NewHub(), events.New(), analytics.NoopClient{}, nil, RouterOptions{})

	const pattern = "/api/chat/sessions/{sessionId}/messages/{messageId}/turn"
	mounted := false
	if err := chi.Walk(router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		if method == http.MethodDelete && route == pattern {
			mounted = true
		}
		return nil
	}); err != nil {
		t.Fatalf("walk router: %v", err)
	}
	if !mounted {
		t.Fatalf("%s %s is not mounted", http.MethodDelete, pattern)
	}

	req := httptest.NewRequest(http.MethodDelete,
		"/api/chat/sessions/00000000-0000-0000-0000-000000000001/messages/00000000-0000-0000-0000-000000000002/turn", nil)
	req.Header.Set("X-Workspace-ID", testWorkspaceID)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	if rec.Code == http.StatusNotFound {
		t.Fatalf("route answers 404: the handler is mounted but no route matched")
	}
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated delete-turn: expected 401, got %d: %s", rec.Code, rec.Body.String())
	}
}
