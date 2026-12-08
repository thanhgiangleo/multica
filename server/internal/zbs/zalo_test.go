package zbs

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/zbs/zalo"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestZaloBindingRedeemRequiresMembershipAndInvokePermission(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	ctx := context.Background()
	agentID := dbfx.Agent(t, "zalo-binding-policy", handlerTestRuntimeID(t), testutil.Cols{
		"permission_mode": "public_to",
		"visibility":      "workspace",
		"owner_id":        testUserID,
	})
	installationID := dbfx.Insert(t, "channel_installation", testutil.Cols{
		"workspace_id":      testWorkspaceID,
		"agent_id":          agentID,
		"channel_type":      "zalo",
		"config":            testutil.Raw("'{}'::jsonb"),
		"installer_user_id": testUserID,
		"status":            "active",
	})
	t.Cleanup(func() {
		_, _ = testPool.Exec(context.Background(), `DELETE FROM channel_user_binding WHERE installation_id = $1`, installationID)
		_, _ = testPool.Exec(context.Background(), `DELETE FROM channel_binding_token WHERE installation_id = $1`, installationID)
	})
	service := zalo.NewBindingTokenService(testHandler.Queries, testPool)
	token, err := service.Mint(ctx, parseUUID(testWorkspaceID), parseUUID(installationID), "zalo-binding-policy-user")
	if err != nil {
		t.Fatalf("mint token: %v", err)
	}
	outsiderID := dbfx.User(t, "Zalo policy outsider", "zalo-policy-outsider@multica.test")
	if _, err := service.RedeemAndBind(ctx, token.Raw, parseUUID(outsiderID)); !errors.Is(err, zalo.ErrBindingNotWorkspaceMember) {
		t.Fatalf("outsider redeem: want ErrBindingNotWorkspaceMember, got %v", err)
	}
	memberID := dbfx.User(t, "Zalo policy member", "zalo-policy-member@multica.test")
	dbfx.Member(t, testWorkspaceID, memberID, "member")
	if _, err := service.RedeemAndBind(ctx, token.Raw, parseUUID(memberID)); !errors.Is(err, zalo.ErrBindingNotAllowed) {
		t.Fatalf("untargeted member redeem: want ErrBindingNotAllowed, got %v", err)
	}
	dbfx.Insert(t, "agent_invocation_target", testutil.Cols{
		"agent_id": agentID, "target_type": "member", "target_id": memberID,
	})
	if _, err := service.RedeemAndBind(ctx, token.Raw, parseUUID(memberID)); err != nil {
		t.Fatalf("targeted member redeem same token: %v", err)
	}
	if _, err := service.RedeemAndBind(ctx, token.Raw, parseUUID(memberID)); !errors.Is(err, zalo.ErrBindingTokenInvalid) {
		t.Fatalf("replayed token: want ErrBindingTokenInvalid, got %v", err)
	}

	revoked, err := service.Mint(ctx, parseUUID(testWorkspaceID), parseUUID(installationID), "zalo-binding-policy-revoked")
	if err != nil {
		t.Fatalf("mint token before revoke: %v", err)
	}
	if err := testHandler.Queries.SetChannelInstallationStatus(ctx, db.SetChannelInstallationStatusParams{
		ID: parseUUID(installationID), Status: "revoked",
	}); err != nil {
		t.Fatalf("revoke installation: %v", err)
	}
	if _, err := service.RedeemAndBind(ctx, revoked.Raw, parseUUID(memberID)); !errors.Is(err, zalo.ErrBindingTokenInvalid) {
		t.Fatalf("revoked installation redeem: want ErrBindingTokenInvalid, got %v", err)
	}
}

func TestZaloHandlersRejectUnconfiguredDeployment(t *testing.T) {
	h := New(&handler.Handler{})
	list := httptest.NewRecorder()
	h.ListZaloInstallations(list, httptest.NewRequest(http.MethodGet, "/api/workspaces/x/zalo/installations", nil))
	if list.Code != http.StatusOK {
		t.Fatalf("unconfigured list: status %d body=%s", list.Code, list.Body.String())
	}
	var response struct {
		Installations    []any `json:"installations"`
		Configured       bool  `json:"configured"`
		InstallSupported bool  `json:"install_supported"`
	}
	if err := json.Unmarshal(list.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if response.Configured || response.InstallSupported || len(response.Installations) != 0 {
		t.Fatalf("unconfigured list exposed install: %+v", response)
	}
	for _, tc := range []struct {
		name, method, path, body string
		run                      func(*Handler, http.ResponseWriter, *http.Request)
	}{
		{"install", http.MethodPost, "/api/workspaces/x/zalo/install?agent_id=y", `{"bot_token":"placeholder"}`, (*Handler).RegisterZaloBot},
		{"revoke", http.MethodDelete, "/api/workspaces/x/zalo/installations/y", "", (*Handler).RevokeZaloInstallation},
		{"redeem", http.MethodPost, "/api/zalo/binding/redeem", `{"token":"placeholder"}`, (*Handler).RedeemZaloBindingToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			tc.run(h, w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
			if w.Code != http.StatusForbidden {
				t.Fatalf("unconfigured %s: status %d body=%s", tc.name, w.Code, w.Body.String())
			}
		})
	}
}

func TestZaloInstallationResponseHidesStoredCredential(t *testing.T) {
	now := time.Date(2026, 9, 4, 0, 0, 0, 0, time.UTC)
	row := db.ChannelInstallation{
		ID:              parseUUID("11111111-1111-1111-1111-111111111111"),
		WorkspaceID:     parseUUID("22222222-2222-2222-2222-222222222222"),
		AgentID:         parseUUID("33333333-3333-3333-3333-333333333333"),
		InstallerUserID: parseUUID("44444444-4444-4444-4444-444444444444"),
		Status:          "active",
		Config:          json.RawMessage(`{"app_id":"bot-1","bot_name":"example","account_name":"example","bot_token_encrypted":"ciphertext-sentinel"}`),
		InstalledAt:     pgtype.Timestamptz{Time: now, Valid: true},
		CreatedAt:       pgtype.Timestamptz{Time: now, Valid: true},
		UpdatedAt:       pgtype.Timestamptz{Time: now, Valid: true},
	}
	got := zaloInstallationToResponse(row)
	if got.BotID != "bot-1" || got.BotName != "example" {
		t.Fatalf("public identity: %+v", got)
	}
	payload, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	if strings.Contains(string(payload), "ciphertext-sentinel") || strings.Contains(string(payload), "bot_token") {
		t.Fatalf("management response exposed credential: %s", payload)
	}
}
