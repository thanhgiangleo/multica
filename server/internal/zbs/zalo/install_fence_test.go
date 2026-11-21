package zalo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func freshConfig(t *testing.T) []byte {
	t.Helper()
	config, err := json.Marshal(installConfig{AppID: uuid.NewString(), BotTokenEncrypted: base64.StdEncoding.EncodeToString([]byte(uuid.NewString()))})
	if err != nil {
		t.Fatal(err)
	}
	return config
}

func TestInstallGenerationChangesWithConfig(t *testing.T) {
	a, b := freshConfig(t), freshConfig(t)
	if installGeneration(a) != installGeneration(append([]byte(nil), a...)) {
		t.Fatal("generation must be stable for identical config")
	}
	if installGeneration(a) == installGeneration(b) {
		t.Fatal("a re-install must yield a new generation")
	}
}

func TestNextInstallGenerationPreservesOnlyLiveSameBotEpoch(t *testing.T) {
	agentID := testUUID()
	previous := db.ChannelInstallation{
		AgentID: agentID,
		Status:  "active",
		Config:  []byte(`{"app_id":"same-bot","bot_token_encrypted":"old","generation":"live-epoch"}`),
	}
	if got := nextInstallGeneration([]db.ChannelInstallation{previous}, agentID, "same-bot"); got != "live-epoch" {
		t.Fatalf("live same-bot rotation generation = %q, want preserved epoch", got)
	}
	previous.Status = "revoked"
	if got := nextInstallGeneration([]db.ChannelInstallation{previous}, agentID, "same-bot"); got == "live-epoch" {
		t.Fatal("reinstall after revoke reused prior epoch")
	}
	previous.Status = "active"
	if got := nextInstallGeneration([]db.ChannelInstallation{previous}, agentID, "other-bot"); got == "live-epoch" {
		t.Fatal("bot swap reused prior epoch")
	}
}

func TestOutboundStopsBetweenChunksWhenInstallationChanges(t *testing.T) {
	var f *fakeDeliveryDB
	sends := 0
	o, fx, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		sends++
		successReply(w, r)
		// The installation is re-installed after the first chunk lands.
		f.installation.Config = freshConfig(t)
	})
	defer closeServer()
	f = fx
	f.message.Content = strings.Repeat("a", maxMessageRunes) + "\n\n" + strings.Repeat("b", maxMessageRunes)
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if sends != 1 || f.settlements != 1 || f.turn.ChunksSent != 1 {
		t.Fatalf("sends=%d settlements=%d chunks=%d", sends, f.settlements, f.turn.ChunksSent)
	}
}

func TestOutboundStopsOnCredentialRotationWithinSameEpoch(t *testing.T) {
	var f *fakeDeliveryDB
	sends := 0
	o, fixture, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		sends++
		successReply(w, r)
		var cfg installConfig
		if err := json.Unmarshal(f.installation.Config, &cfg); err != nil {
			t.Error(err)
			return
		}
		cfg.BotTokenEncrypted = base64.StdEncoding.EncodeToString([]byte("rotated-test-token"))
		f.installation.Config, _ = json.Marshal(cfg)
	})
	defer closeServer()
	f = fixture
	var cfg installConfig
	if err := json.Unmarshal(f.installation.Config, &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Generation = "same-live-epoch"
	f.installation.Config, _ = json.Marshal(cfg)
	f.message.Content = strings.Repeat("a", maxMessageRunes) + "\n\n" + strings.Repeat("b", maxMessageRunes)
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if installGeneration(f.installation.Config) != "same-live-epoch" || sends != 1 || f.settlements != 1 {
		t.Fatalf("epoch=%s sends=%d settlements=%d", installGeneration(f.installation.Config), sends, f.settlements)
	}
}

func TestOutboundStopsWhenRevokedOrRouteCleared(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*fakeDeliveryDB)
	}{
		{"revoked", func(f *fakeDeliveryDB) { f.installation.Status = "revoked" }},
		{"route moved", func(f *fakeDeliveryDB) { f.delivery.ChannelChatID = "other-chat" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f *fakeDeliveryDB
			sends := 0
			o, fx, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) {
				sends++
				successReply(w, r)
				tc.mutate(f)
			})
			defer closeServer()
			f = fx
			f.message.Content = strings.Repeat("a", maxMessageRunes) + "\n\n" + strings.Repeat("b", maxMessageRunes)
			if err := o.deliverTask(context.Background(), id); err != nil {
				t.Fatal(err)
			}
			if sends != 1 || f.settlements != 1 {
				t.Fatalf("sends=%d settlements=%d", sends, f.settlements)
			}
		})
	}
}

type fakeInstallationReader struct{ row db.ChannelInstallation }

func (f fakeInstallationReader) GetChannelInstallation(context.Context, db.GetChannelInstallationParams) (db.ChannelInstallation, error) {
	return f.row, nil
}

func TestOutcomeReplySkippedAfterReinstallOrRevoke(t *testing.T) {
	routed := db.ChannelInstallation{ID: testUUID(), Status: "active", Config: freshConfig(t)}
	for name, current := range map[string]db.ChannelInstallation{
		"reinstalled": {ID: routed.ID, Status: "active", Config: freshConfig(t)},
		"revoked":     {ID: routed.ID, Status: "revoked", Config: routed.Config},
	} {
		t.Run(name, func(t *testing.T) {
			r := NewOutboundReplier(OutboundReplierConfig{Installations: fakeInstallationReader{current}, APIBase: "https://127.0.0.1:1"})
			inst := engine.ResolvedInstallation{ID: routed.ID, Platform: routed}
			msg := channel.InboundMessage{Source: channel.Source{ChatID: "chat"}}
			// A send attempt would fail against the closed port; nil proves it was skipped.
			if err := r.post(context.Background(), inst, msg, "hello"); err != nil {
				t.Fatalf("stale reply was attempted: %v", err)
			}
		})
	}
}
