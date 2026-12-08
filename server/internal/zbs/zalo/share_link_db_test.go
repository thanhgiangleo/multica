package zalo

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/internal/util/secretbox"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// Needs a real Postgres: the row lock and the config merge live in SQL.
func TestSetShareLinkOnTheInstallationRow(t *testing.T) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		t.Skipf("database unavailable: %v", err)
	}
	fx := testutil.New(pool, "", "")
	workspaceID := fx.Insert(t, "workspace", testutil.Cols{
		"name": "Zalo share link", "slug": "zalo-link-" + uuid.NewString(), "description": "",
	})
	runtimeID := fx.Insert(t, "agent_runtime", testutil.Cols{
		"workspace_id": workspaceID, "name": "Zalo link runtime", "runtime_mode": "local", "provider": "multica_daemon",
	})
	agentID := fx.Insert(t, "agent", testutil.Cols{
		"workspace_id": workspaceID, "name": "Zalo link agent", "runtime_mode": "local", "runtime_id": runtimeID,
	})
	box, err := secretbox.New(make([]byte, secretbox.KeySize))
	if err != nil {
		t.Fatal(err)
	}
	svc, err := NewInstallService(db.New(pool), pool, box, nil)
	if err != nil {
		t.Fatal(err)
	}
	ws, agent := parseTestUUID(t, workspaceID), parseTestUUID(t, agentID)
	install := func(botID, credential string) db.ChannelInstallation {
		t.Helper()
		row, err := svc.persistInstall(ctx, installPersist{
			wsID: ws, agentID: agent, installerID: parseTestUUID(t, uuid.NewString()),
			appIDKey: botID, configJSON: []byte(`{"app_id":"` + botID + `","bot_token_encrypted":"` + credential + `"}`),
		})
		if err != nil {
			t.Fatalf("install %s: %v", botID, err)
		}
		return row
	}
	botID := "zalo-link-" + uuid.NewString()
	row := install(botID, "token-one")
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `DELETE FROM channel_installation WHERE id = $1`, row.ID)
	})
	configOf := func(r db.ChannelInstallation) map[string]string {
		t.Helper()
		var cfg map[string]string
		if err := json.Unmarshal(r.Config, &cfg); err != nil {
			t.Fatalf("decode config: %v", err)
		}
		return cfg
	}

	const link = "https://zalo.me/1315703618739965442"
	saved, err := svc.SetShareLink(ctx, row.ID, ws, " "+link+" ")
	if err != nil {
		t.Fatalf("SetShareLink: %v", err)
	}
	cfg := configOf(saved)
	if cfg["share_link"] != link {
		t.Errorf("share_link = %q, want %q", cfg["share_link"], link)
	}
	if cfg["bot_token_encrypted"] != "token-one" || cfg["app_id"] != botID {
		t.Errorf("saving the link must keep the token and bot id, got %v", cfg)
	}

	if _, err := svc.SetShareLink(ctx, row.ID, ws, "https://example.com/1"); !errors.Is(err, ErrInvalidShareLink) {
		t.Errorf("foreign host err = %v, want ErrInvalidShareLink", err)
	}
	if reloaded, _ := svc.GetInWorkspace(ctx, row.ID, ws); configOf(reloaded)["share_link"] != link {
		t.Error("a rejected link must leave the stored one untouched")
	}

	otherWorkspace := parseTestUUID(t, uuid.NewString())
	if _, err := svc.SetShareLink(ctx, row.ID, otherWorkspace, link); !errors.Is(err, ErrInstallationNotFound) {
		t.Errorf("foreign workspace err = %v, want ErrInstallationNotFound", err)
	}

	// Credential rotation of the same bot rewrites the whole config; the link stays.
	rotated := install(botID, "token-two")
	if cfg := configOf(rotated); cfg["share_link"] != link || cfg["bot_token_encrypted"] != "token-two" {
		t.Errorf("same-bot reinstall must keep the link and take the new token, got %v", cfg)
	}
	// A different bot is a different chat: it must not inherit the link.
	swapped := install("zalo-link-other-"+uuid.NewString(), "token-three")
	if _, present := configOf(swapped)["share_link"]; present {
		t.Error("a swapped-in bot must not inherit the previous bot's link")
	}

	// Clearing removes only the link.
	cleared, err := svc.SetShareLink(ctx, swapped.ID, ws, "")
	if err != nil {
		t.Fatalf("clear: %v", err)
	}
	if _, present := configOf(cleared)["share_link"]; present {
		t.Error("an empty link must clear share_link")
	}

	// A revoked installation cannot be edited.
	if err := svc.Revoke(ctx, swapped.ID, parseTestUUID(t, uuid.NewString())); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if _, err := svc.SetShareLink(ctx, swapped.ID, ws, link); !errors.Is(err, ErrInstallationNotFound) {
		t.Errorf("revoked installation err = %v, want ErrInstallationNotFound", err)
	}
}
