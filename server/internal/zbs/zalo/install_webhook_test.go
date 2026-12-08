package zalo

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// webhookInfoServer answers getMe with a usable bot and getWebhookInfo with the
// given status/body. Zalo answers 404 "Not Found" for a bot whose webhook
// record was never created, which is not a webhook conflict.
func webhookInfoServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/getMe"):
			_, _ = io.WriteString(w, `{"ok":true,"result":{"id":"12345","display_name":"Helper","account_name":"bot.helper"}}`)
		case strings.HasSuffix(r.URL.Path, "/getWebhookInfo"):
			w.WriteHeader(status)
			_, _ = io.WriteString(w, body)
		default:
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func registerAgainstWebhookServer(t *testing.T, srv *httptest.Server) (db.ChannelInstallation, *fakeZaloInstallTx, error) {
	t.Helper()
	workspaceID, agentID, installationID := mediaTestUUID(11), mediaTestUUID(12), mediaTestUUID(13)
	q := &fakeZaloInstallQueries{listed: []db.ChannelInstallation{{
		ID: installationID, WorkspaceID: workspaceID, AgentID: agentID, Status: "active",
	}}}
	tx := &fakeZaloInstallTx{}
	svc := newZaloGuestInstallService(t, q, tx)
	svc.apiBase = srv.URL
	svc.httpClient = srv.Client()
	inst, err := svc.Register(context.Background(), RegisterParams{
		WorkspaceID: workspaceID, AgentID: agentID, InitiatorID: mediaTestUUID(14),
		BotToken: "12345:webhook-test-token",
	})
	return inst, tx, err
}

// Zalo returns 404 when the bot's webhook record was never created. That is
// "no webhook configured", not an unverifiable credential: the install must
// proceed instead of failing with a 503 that tells the user to check the network.
func TestZaloInstallTreats404WebhookInfoAsNoWebhook(t *testing.T) {
	srv := webhookInfoServer(t, http.StatusNotFound, `{"ok":false,"description":"Not Found","error_code":404}`)

	inst, tx, err := registerAgainstWebhookServer(t, srv)
	if err != nil {
		t.Fatalf("404 getWebhookInfo must not block install: %v", err)
	}
	if !tx.committed {
		t.Fatal("install with a 404 webhook check did not commit")
	}
	var cfg installConfig
	if err := json.Unmarshal(inst.Config, &cfg); err != nil {
		t.Fatalf("decode installation config: %v", err)
	}
	if cfg.AppID != "12345" {
		t.Fatalf("installed bot id = %q, want 12345", cfg.AppID)
	}
}

// A webhook that IS configured must still be refused: long polling and
// webhooks are mutually exclusive.
func TestZaloInstallRefusesConfiguredWebhook(t *testing.T) {
	srv := webhookInfoServer(t, http.StatusOK, `{"ok":true,"result":{"url":"https://example.invalid/hook"},"error_code":0}`)

	_, tx, err := registerAgainstWebhookServer(t, srv)
	if !errors.Is(err, ErrWebhookConfigured) {
		t.Fatalf("configured webhook error = %v, want ErrWebhookConfigured", err)
	}
	if tx.committed {
		t.Fatal("install committed despite a configured webhook")
	}
}

// Only 404 means "never created". Every other failure still means Multica could
// not verify the credential, and must not be reported as a webhook conflict.
func TestZaloInstallWebhookInfoFailureStaysUnverifiable(t *testing.T) {
	srv := webhookInfoServer(t, http.StatusInternalServerError, `{"ok":false,"description":"Internal Server Error","error_code":500}`)

	_, tx, err := registerAgainstWebhookServer(t, srv)
	if !errors.Is(err, ErrCredentialsUnverifiable) {
		t.Fatalf("500 getWebhookInfo error = %v, want ErrCredentialsUnverifiable", err)
	}
	if errors.Is(err, ErrWebhookConfigured) {
		t.Fatal("500 reported as a webhook conflict")
	}
	if tx.committed {
		t.Fatal("install committed after a failed webhook check")
	}
}
