package zalo

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type fakePairService struct {
	admitErr  error
	redeemErr error
	admits    int
	redeemed  []string
	failures  int
	exceeded  string
}

func (f *fakePairService) RecordPairFailure(context.Context, pgtype.UUID) (string, error) {
	f.failures++
	return f.exceeded, nil
}

func (f *fakePairService) AdmitPairAttempt(context.Context, pgtype.UUID, string) error {
	f.admits++
	return f.admitErr
}

func (f *fakePairService) Redeem(_ context.Context, _ pgtype.UUID, _ string, code, _ string) (db.ZaloGuestGrant, error) {
	f.redeemed = append(f.redeemed, code)
	return db.ZaloGuestGrant{}, f.redeemErr
}

type capturedSend struct{ chatID, text string }

// pairServer serves one getUpdates batch and records sendMessage calls.
func pairServer(t *testing.T, updates string, sends *[]capturedSend) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/getUpdates"):
			_, _ = io.WriteString(w, updates)
		case strings.HasSuffix(r.URL.Path, "/sendMessage"):
			var body struct {
				ChatID string `json:"chat_id"`
				Text   string `json:"text"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			*sends = append(*sends, capturedSend{body.ChatID, body.Text})
			_, _ = io.WriteString(w, `{"ok":true,"result":{"message_id":"r"}}`)
		default:
			t.Errorf("unexpected method: %s", r.URL.Path)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func textUpdate(id, chatType, from, text string) string {
	b, _ := json.Marshal(Update{EventName: "message.text.received", Message: Message{
		MessageID: ZaloID(id), From: Sender{ID: ZaloID(from), DisplayName: "Guest"},
		Chat: Chat{ID: ZaloID("chat-" + chatType), ChatType: chatType}, Text: text,
	}})
	return string(b)
}

func TestPairCommandIsInterceptedBeforeInboxRecentContextAndLogs(t *testing.T) {
	code := strings.Repeat("a", 43)
	secretMalformed := "short-secret-value"
	updates := `{"ok":true,"result":[` + strings.Join([]string{
		textUpdate("1", "PRIVATE", "u1", "/pair "+code),
		textUpdate("2", "PRIVATE", "u1", "/pair "+secretMalformed),
		textUpdate("3", "GROUP", "u2", "/pair "+code),
		textUpdate("4", "GROUP", "u2", "@Helper /pair "+code),
		textUpdate("5", "GROUP", "u2", "hey @Helper please /pair "+secretMalformed),
		textUpdate("6", "PRIVATE", "u1", "end"),
	}, ",") + `]}`
	var sends []capturedSend
	srv := pairServer(t, updates, &sends)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var logs bytes.Buffer
	var persisted, dispatched []channel.InboundMessage
	guest := &fakePairService{}
	c := &zaloChannel{botID: "bot", botName: "Helper", api: newBotAPI(srv.URL, "test-token", srv.Client()),
		logger: slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		recent: newRecentContextBuffer(DefaultRecentContextSize), guest: guest, installationID: testUUID(),
		inbox: fakeInboundInbox(func(_ context.Context, msg channel.InboundMessage) error {
			persisted = append(persisted, msg)
			cancel()
			return nil
		}),
		handler: func(_ context.Context, msg channel.InboundMessage) error {
			dispatched = append(dispatched, msg)
			return nil
		},
	}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if len(persisted) != 1 || persisted[0].Text != "end" || len(dispatched) != 0 {
		t.Fatalf("persisted=%+v dispatched=%+v; pair commands must not reach the inbox", persisted, dispatched)
	}
	if got := c.recent.Snapshot("chat-GROUP", ""); len(got) != 0 {
		t.Fatalf("pair commands leaked into recent group context: %+v", got)
	}
	if len(guest.redeemed) != 1 || guest.redeemed[0] != code || guest.admits != 2 {
		t.Fatalf("redeemed=%v admits=%d; private malformed attempt is counted without its secret", guest.redeemed, guest.admits)
	}
	if len(sends) != 2 || sends[0].chatID != "chat-PRIVATE" || sends[1].chatID != "chat-PRIVATE" {
		t.Fatalf("pair replies=%+v; only private attempts are answered, groups are swallowed", sends)
	}
	if !strings.Contains(sends[0].text, "paired") || !strings.Contains(sends[1].text, "invalid") {
		t.Fatalf("pair reply texts=%+v", sends)
	}
	for _, s := range sends {
		if strings.Contains(s.text, code) || strings.Contains(s.text, secretMalformed) {
			t.Fatalf("pair reply echoes the secret: %q", s.text)
		}
	}
	if strings.Contains(logs.String(), code) || strings.Contains(logs.String(), secretMalformed) {
		t.Fatalf("logs contain pairing secret: %s", logs.String())
	}
}

func TestPairCommandWithoutGuestServiceAnswersInvalidAndStaysPrivate(t *testing.T) {
	code := strings.Repeat("b", 43)
	updates := `{"ok":true,"result":[` + textUpdate("1", "PRIVATE", "u1", "/pair "+code) + "," + textUpdate("2", "PRIVATE", "u1", "end") + `]}`
	var sends []capturedSend
	srv := pairServer(t, updates, &sends)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var dispatched []channel.InboundMessage
	c := &zaloChannel{botID: "bot", botName: "Helper", api: newBotAPI(srv.URL, "test-token", srv.Client()), logger: slog.Default(),
		handler: func(_ context.Context, msg channel.InboundMessage) error {
			dispatched = append(dispatched, msg)
			cancel()
			return nil
		}}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if len(dispatched) != 1 || dispatched[0].Text != "end" {
		t.Fatalf("dispatched=%+v", dispatched)
	}
	if len(sends) != 1 || !strings.Contains(sends[0].text, "invalid") {
		t.Fatalf("sends=%+v", sends)
	}
}

func TestPairThrottleNeverRedeems(t *testing.T) {
	code := strings.Repeat("c", 43)
	updates := `{"ok":true,"result":[` + textUpdate("1", "PRIVATE", "u1", "/pair "+code) + "," + textUpdate("2", "PRIVATE", "u1", "end") + `]}`
	var sends []capturedSend
	srv := pairServer(t, updates, &sends)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	guest := &fakePairService{admitErr: ErrGuestThrottled}
	c := &zaloChannel{botID: "bot", botName: "Helper", api: newBotAPI(srv.URL, "test-token", srv.Client()), logger: slog.Default(), guest: guest,
		handler: func(context.Context, channel.InboundMessage) error { cancel(); return nil }}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if len(guest.redeemed) != 0 || len(sends) != 1 || sends[0].text != guestPairUnavailable {
		t.Fatalf("throttled: redeemed=%v sends=%+v", guest.redeemed, sends)
	}
}

func TestZaloGuestPairCommandCoversCaptionAndMention(t *testing.T) {
	code := strings.Repeat("d", 43)
	for _, tc := range []struct {
		text, caption, wantCode string
		consumed                bool
	}{
		{"/pair " + code, "", code, true},
		{"", "/pair " + code, code, true},
		{"@Helper /pair " + code, "", code, true},
		{"@Other /pair " + code, "", "", true},
		{"note /pair@bot x", "", "", true},
		{"@Other /start " + code, "", "", true},
		{"/pairing", "", "", false},
		{"hello", "", "", false},
	} {
		got, consumed := zaloGuestPairCommand(tc.text, tc.caption, "Helper")
		if got != tc.wantCode || consumed != tc.consumed {
			t.Errorf("text=%q caption=%q: code=%q consumed=%v", tc.text, tc.caption, got, consumed)
		}
	}
}
