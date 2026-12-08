package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/testutil"
)

// TestZBSRouteGatesThroughServer pins the gates the server composition root
// puts in front of fork routes: Zalo installation changes are admin-only, and
// binding redemption is user-scoped but still requires a session.
func TestZBSRouteGatesThroughServer(t *testing.T) {
	if testServer == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	fx := testutil.New(testPool, testWorkspaceID, testUserID)
	suffix := uuid.NewString()[:8]
	email := "zbs-route-member-" + suffix + "@multica.test"
	memberID := fx.User(t, "ZBS route member "+suffix, email)
	fx.Member(t, testWorkspaceID, memberID, "member")
	memberToken, err := generateTestJWT(memberID, email, "ZBS route member "+suffix)
	if err != nil {
		t.Fatalf("generate member JWT: %v", err)
	}

	do := func(t *testing.T, method, path, token string, body any) (int, string) {
		t.Helper()
		var reader io.Reader
		if body != nil {
			b, err := json.Marshal(body)
			if err != nil {
				t.Fatalf("marshal body: %v", err)
			}
			reader = bytes.NewReader(b)
		}
		req, err := http.NewRequest(method, testServer.URL+path, reader)
		if err != nil {
			t.Fatalf("new request: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("request failed: %v", err)
		}
		defer resp.Body.Close()
		out, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		return resp.StatusCode, string(out)
	}

	workspacePath := "/api/workspaces/" + testWorkspaceID
	// ownerStatus/ownerBody are the handler's answer once the role gate admits
	// the owner and the Zalo key is configured; without the key it is disabled.
	adminOnly := []struct {
		name, method, path string
		ownerStatus        int
		ownerBody          string
	}{
		{"revoke zalo installation", http.MethodDelete, workspacePath + "/zalo/installations/" + uuid.NewString(), http.StatusNotFound, "zalo installation not found"},
		{"register zalo bot", http.MethodPost, workspacePath + "/zalo/install", http.StatusBadRequest, "agent_id is required"},
	}
	for _, route := range adminOnly {
		t.Run(route.name, func(t *testing.T) {
			status, body := do(t, route.method, route.path, memberToken, map[string]any{})
			if status != http.StatusForbidden || !strings.Contains(body, "insufficient permissions") {
				t.Fatalf("member: status=%d body=%s, want 403 insufficient permissions", status, body)
			}
			status, body = do(t, route.method, route.path, testToken, map[string]any{})
			disabled := status == http.StatusForbidden && strings.Contains(body, "zalo_not_configured")
			handled := status == route.ownerStatus && strings.Contains(body, route.ownerBody)
			if !disabled && !handled {
				t.Fatalf("owner did not reach the handler: status=%d body=%s, want %d %q or zalo_not_configured", status, body, route.ownerStatus, route.ownerBody)
			}
		})
	}

	t.Run("redeem zalo binding", func(t *testing.T) {
		const path = "/api/zalo/binding/redeem"
		if status, body := do(t, http.MethodPost, path, "", map[string]any{}); status != http.StatusUnauthorized {
			t.Fatalf("anonymous: status=%d body=%s, want 401", status, body)
		}
		// Without a workspace header the handler still answers: disabled when
		// the Zalo key is absent, otherwise a validation error for the token.
		status, body := do(t, http.MethodPost, path, memberToken, map[string]any{})
		reached := (status == http.StatusForbidden && strings.Contains(body, "zalo_not_configured")) ||
			(status == http.StatusBadRequest && strings.Contains(body, "token is required"))
		if !reached {
			t.Fatalf("signed-in redeem did not reach the handler: status=%d body=%s", status, body)
		}
	})
}
