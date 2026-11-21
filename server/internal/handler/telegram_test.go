package handler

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

	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/testutil"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestTelegramBindingRedeemInvokePolicyMatrix(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	ctx := context.Background()

	type bindingFixture struct {
		service        *telegram.BindingTokenService
		installationID string
		token          telegram.BindingToken
	}
	newBindingFixture := func(t *testing.T, agentID, suffix string) bindingFixture {
		t.Helper()
		installationID := dbfx.Insert(t, "channel_installation", testutil.Cols{
			"workspace_id":      testWorkspaceID,
			"agent_id":          agentID,
			"channel_type":      "telegram",
			"config":            testutil.Raw("'{}'::jsonb"),
			"installer_user_id": testUserID,
			"status":            "active",
		})
		service := telegram.NewBindingTokenService(testHandler.Queries, testPool)
		token, err := service.Mint(ctx, parseUUID(testWorkspaceID), parseUUID(installationID), "telegram-policy-"+suffix)
		if err != nil {
			t.Fatalf("mint token: %v", err)
		}
		t.Cleanup(func() {
			_, _ = testPool.Exec(context.Background(), `DELETE FROM channel_user_binding WHERE installation_id = $1`, installationID)
			_, _ = testPool.Exec(context.Background(), `DELETE FROM channel_binding_token WHERE installation_id = $1`, installationID)
		})
		return bindingFixture{service: service, installationID: installationID, token: token}
	}
	newMember := func(t *testing.T, suffix, role string) string {
		t.Helper()
		userID := dbfx.User(t, "Telegram policy "+suffix, "telegram-policy-"+suffix+"@multica.test")
		dbfx.Member(t, testWorkspaceID, userID, role)
		return userID
	}
	newPublicAgent := func(t *testing.T, suffix string) string {
		t.Helper()
		return dbfx.Agent(t, "telegram-policy-"+suffix, handlerTestRuntimeID(t), testutil.Cols{
			"permission_mode": "public_to",
			"visibility":      "workspace",
			"owner_id":        testUserID,
		})
	}

	t.Run("agent owner can pair private agent and token stays one-time", func(t *testing.T) {
		agentID := dbfx.Agent(t, "telegram-policy-private-owner", handlerTestRuntimeID(t))
		fx := newBindingFixture(t, agentID, "private-owner")
		if _, err := fx.service.RedeemAndBind(ctx, fx.token.Raw, parseUUID(testUserID)); err != nil {
			t.Fatalf("owner redeem: %v", err)
		}
		if _, err := fx.service.RedeemAndBind(ctx, fx.token.Raw, parseUUID(testUserID)); !errors.Is(err, telegram.ErrBindingTokenInvalid) {
			t.Fatalf("second redeem: want ErrBindingTokenInvalid, got %v", err)
		}
	})

	t.Run("workspace admin does not bypass private agent and denial does not burn token", func(t *testing.T) {
		agentID := dbfx.Agent(t, "telegram-policy-private-admin", handlerTestRuntimeID(t))
		adminID := newMember(t, "private-admin", "admin")
		fx := newBindingFixture(t, agentID, "private-admin")
		if _, err := fx.service.RedeemAndBind(ctx, fx.token.Raw, parseUUID(adminID)); !errors.Is(err, telegram.ErrBindingNotAllowed) {
			t.Fatalf("admin redeem: want ErrBindingNotAllowed, got %v", err)
		}
		if _, err := fx.service.RedeemAndBind(ctx, fx.token.Raw, parseUUID(testUserID)); err != nil {
			t.Fatalf("owner redeem same token after denied admin: %v", err)
		}
	})

	t.Run("workspace-public agent allows a workspace member", func(t *testing.T) {
		agentID := newPublicAgent(t, "workspace-public")
		dbfx.Insert(t, "agent_invocation_target", testutil.Cols{
			"agent_id": agentID, "target_type": "workspace", "target_id": testWorkspaceID,
		})
		memberID := newMember(t, "workspace-public", "member")
		fx := newBindingFixture(t, agentID, "workspace-public")
		if _, err := fx.service.RedeemAndBind(ctx, fx.token.Raw, parseUUID(memberID)); err != nil {
			t.Fatalf("workspace-public member redeem: %v", err)
		}
	})

	t.Run("member allow-list admits only the listed member and denial does not burn token", func(t *testing.T) {
		agentID := newPublicAgent(t, "member-target")
		listedID := newMember(t, "member-target-listed", "member")
		unlistedID := newMember(t, "member-target-unlisted", "member")
		dbfx.Insert(t, "agent_invocation_target", testutil.Cols{
			"agent_id": agentID, "target_type": "member", "target_id": listedID,
		})

		listed := newBindingFixture(t, agentID, "member-target-listed")
		if _, err := listed.service.RedeemAndBind(ctx, listed.token.Raw, parseUUID(listedID)); err != nil {
			t.Fatalf("allow-listed member redeem: %v", err)
		}

		unlistedToken, err := listed.service.Mint(ctx, parseUUID(testWorkspaceID), parseUUID(listed.installationID), "telegram-policy-member-target-unlisted")
		if err != nil {
			t.Fatalf("mint unlisted member token: %v", err)
		}
		unlisted := bindingFixture{
			service:        listed.service,
			installationID: listed.installationID,
			token:          unlistedToken,
		}
		if _, err := unlisted.service.RedeemAndBind(ctx, unlisted.token.Raw, parseUUID(unlistedID)); !errors.Is(err, telegram.ErrBindingNotAllowed) {
			t.Fatalf("unlisted member redeem: want ErrBindingNotAllowed, got %v", err)
		}
		dbfx.Insert(t, "agent_invocation_target", testutil.Cols{
			"agent_id": agentID, "target_type": "member", "target_id": unlistedID,
		})
		if _, err := unlisted.service.RedeemAndBind(ctx, unlisted.token.Raw, parseUUID(unlistedID)); err != nil {
			t.Fatalf("newly allow-listed member redeem same token: %v", err)
		}
	})

	t.Run("outsider is denied and can retry the same token after joining", func(t *testing.T) {
		agentID := newPublicAgent(t, "outsider")
		dbfx.Insert(t, "agent_invocation_target", testutil.Cols{
			"agent_id": agentID, "target_type": "workspace", "target_id": testWorkspaceID,
		})
		outsiderID := dbfx.User(t, "Telegram policy outsider", "telegram-policy-outsider@multica.test")
		fx := newBindingFixture(t, agentID, "outsider")
		if _, err := fx.service.RedeemAndBind(ctx, fx.token.Raw, parseUUID(outsiderID)); !errors.Is(err, telegram.ErrBindingNotWorkspaceMember) {
			t.Fatalf("outsider redeem: want ErrBindingNotWorkspaceMember, got %v", err)
		}
		dbfx.Member(t, testWorkspaceID, outsiderID, "member")
		if _, err := fx.service.RedeemAndBind(ctx, fx.token.Raw, parseUUID(outsiderID)); err != nil {
			t.Fatalf("joined member redeem same token: %v", err)
		}
	})

	t.Run("token minted before revoke cannot bind to the revoked installation", func(t *testing.T) {
		agentID := dbfx.Agent(t, "telegram-policy-revoked", handlerTestRuntimeID(t))
		fx := newBindingFixture(t, agentID, "revoked")
		if err := testHandler.Queries.SetChannelInstallationStatus(ctx, db.SetChannelInstallationStatusParams{
			ID: parseUUID(fx.installationID), Status: "revoked",
		}); err != nil {
			t.Fatalf("revoke installation: %v", err)
		}
		if _, err := fx.service.RedeemAndBind(ctx, fx.token.Raw, parseUUID(testUserID)); !errors.Is(err, telegram.ErrBindingTokenInvalid) {
			t.Fatalf("revoked installation redeem: want ErrBindingTokenInvalid, got %v", err)
		}
	})
}

func TestListTelegramInstallationsNotConfiguredReturnsEmpty(t *testing.T) {
	h := &Handler{}
	req := httptest.NewRequest(http.MethodGet, "/api/workspaces/x/telegram/installations", nil)
	w := httptest.NewRecorder()

	h.ListTelegramInstallations(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d body=%s", w.Code, w.Body.String())
	}
	var resp struct {
		Installations    []any `json:"installations"`
		Configured       bool  `json:"configured"`
		InstallSupported bool  `json:"install_supported"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp.Configured || resp.InstallSupported || len(resp.Installations) != 0 {
		t.Fatalf("unexpected unconfigured response: %+v", resp)
	}
}

func TestTelegramMutationHandlersRejectUnconfiguredDeployment(t *testing.T) {
	tests := []struct {
		name   string
		method string
		path   string
		body   string
		run    func(*Handler, http.ResponseWriter, *http.Request)
	}{
		{
			name:   "register",
			method: http.MethodPost,
			path:   "/api/workspaces/x/telegram/install?agent_id=y",
			body:   `{"bot_token":"placeholder"}`,
			run:    (*Handler).RegisterTelegramBot,
		},
		{
			name:   "revoke",
			method: http.MethodDelete,
			path:   "/api/workspaces/x/telegram/installations/y",
			run:    (*Handler).RevokeTelegramInstallation,
		},
		{
			name:   "redeem binding",
			method: http.MethodPost,
			path:   "/api/telegram/binding/redeem",
			body:   `{"token":"placeholder"}`,
			run:    (*Handler).RedeemTelegramBindingToken,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := &Handler{}
			req := httptest.NewRequest(tt.method, tt.path, strings.NewReader(tt.body))
			w := httptest.NewRecorder()

			tt.run(h, w, req)

			if w.Code != http.StatusForbidden {
				t.Fatalf("expected 403, got %d body=%s", w.Code, w.Body.String())
			}
		})
	}
}

func TestTelegramInstallationResponseNeverExposesStoredCredential(t *testing.T) {
	now := time.Date(2026, 8, 14, 1, 0, 0, 0, time.UTC)
	row := db.ChannelInstallation{
		ID:              parseUUID("11111111-1111-1111-1111-111111111111"),
		WorkspaceID:     parseUUID("22222222-2222-2222-2222-222222222222"),
		AgentID:         parseUUID("33333333-3333-3333-3333-333333333333"),
		InstallerUserID: parseUUID("44444444-4444-4444-4444-444444444444"),
		Status:          "active",
		Config: json.RawMessage(
			`{"app_id":"123456789","bot_username":"my_test_bot","bot_token_encrypted":"ciphertext-sentinel"}`,
		),
		InstalledAt: pgtype.Timestamptz{Time: now, Valid: true},
		CreatedAt:   pgtype.Timestamptz{Time: now, Valid: true},
		UpdatedAt:   pgtype.Timestamptz{Time: now, Valid: true},
	}

	got := telegramInstallationToResponse(row)
	if got.BotID != "123456789" || got.BotUsername != "my_test_bot" {
		t.Fatalf("public bot identity = %+v", got)
	}
	payload, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("marshal response: %v", err)
	}
	if strings.Contains(string(payload), "ciphertext-sentinel") ||
		strings.Contains(string(payload), "bot_token") {
		t.Fatalf("management response exposed stored credential: %s", payload)
	}
}
