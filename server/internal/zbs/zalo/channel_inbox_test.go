package zalo

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
)

func updatesServer(t *testing.T, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/getUpdates") {
			t.Errorf("unexpected method: %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

type fakeMediaResolver struct{}

func (fakeMediaResolver) HasMedia(msg channel.InboundMessage) bool {
	return msg.Type == channel.MsgTypeImage
}

func (fakeMediaResolver) ResolveMedia(_ context.Context, _ engine.ResolvedInstallation, _ engine.ResolvedIdentity, _, _ pgtype.UUID, msg channel.InboundMessage) channel.InboundMessage {
	return msg
}

func TestGroupMentionCarriesUnaddressedLinesButNotPhotoURL(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := updatesServer(t, `{"ok":true,"result":[
		{"event_name":"message.text.received","message":{"message_id":"1","from":{"id":"a","display_name":"Ann"},"chat":{"id":"g","chat_type":"GROUP"},"text":"deploy is red"}},
		{"event_name":"message.image.received","message":{"message_id":"2","from":{"id":"b","display_name":"Bo"},"chat":{"id":"g","chat_type":"GROUP"},"photo":"https://cdn.example/secret-signed","caption":"log"}},
		{"event_name":"message.text.received","message":{"message_id":"3","from":{"id":"c","display_name":"Cy"},"chat":{"id":"g","chat_type":"GROUP"},"text":"@Helper why?"}}]}`)
	var got []channel.InboundMessage
	c := &zaloChannel{botID: "bot", botName: "Helper", api: newBotAPI(srv.URL, "test-token", srv.Client()), logger: slog.Default(),
		recent: newRecentContextBuffer(DefaultRecentContextSize),
		handler: func(_ context.Context, msg channel.InboundMessage) error {
			got = append(got, msg)
			cancel()
			return nil
		}}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("dispatched = %d, want only the mention", len(got))
	}
	msg := got[0]
	if !strings.Contains(msg.Text, "[Ann]: deploy is red") || !strings.Contains(msg.Text, "[Bo]: [Image]") || !strings.HasSuffix(msg.Text, "why?") {
		t.Fatalf("agent text missing recent context: %q", msg.Text)
	}
	if strings.Contains(msg.Text, "secret-signed") {
		t.Fatalf("photo URL leaked into agent text: %q", msg.Text)
	}
	if msg.CommandText != "why?" {
		t.Fatalf("command text = %q, want member line only", msg.CommandText)
	}
}

func TestImageIsDispatchedOnlyWhenMediaIngestionIsConfigured(t *testing.T) {
	body := `{"ok":true,"result":[{"event_name":"message.image.received","message":{"message_id":"1","from":{"id":"u"},"chat":{"id":"c","chat_type":"PRIVATE"},"photo":"https://cdn.example/p.jpg","caption":"look"}},{"event_name":"message.text.received","message":{"message_id":"2","from":{"id":"u"},"chat":{"id":"c","chat_type":"PRIVATE"},"text":"end"}}]}`
	for _, tc := range []struct {
		name  string
		media engine.MediaResolver
		want  []channel.MsgType
	}{
		{"with media", fakeMediaResolver{}, []channel.MsgType{channel.MsgTypeImage, channel.MsgTypeText}},
		{"without media", nil, []channel.MsgType{channel.MsgTypeText}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			srv := updatesServer(t, body)
			var got []channel.MsgType
			c := &zaloChannel{botID: "bot", api: newBotAPI(srv.URL, "test-token", srv.Client()), logger: slog.Default(), media: tc.media,
				handler: func(_ context.Context, msg channel.InboundMessage) error {
					got = append(got, msg.Type)
					if msg.Type == channel.MsgTypeImage && msg.Text != "[Image]\nlook" {
						t.Errorf("image text = %q", msg.Text)
					}
					if msg.Type == channel.MsgTypeText {
						cancel()
					}
					return nil
				}}
			if err := c.Connect(ctx); err != nil {
				t.Fatal(err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("dispatched %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("dispatched %v, want %v", got, tc.want)
				}
			}
		})
	}
}

type fakeInboundInbox func(context.Context, channel.InboundMessage) error

func (f fakeInboundInbox) Persist(ctx context.Context, _, _ pgtype.UUID, _ string, msg channel.InboundMessage) error {
	return f(ctx, msg)
}

func TestFactoryWithoutInboxDispatchesInline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	srv := updatesServer(t, `{"ok":true,"result":[{"event_name":"message.text.received","message":{"message_id":"1","from":{"id":"u"},"chat":{"id":"c","chat_type":"PRIVATE"},"text":"hello"}}]}`)
	var got []string
	built, err := newZaloFactory(ChannelDeps{APIBase: srv.URL, HTTPClient: srv.Client()})(channel.Config{
		Raw: []byte(`{"app_id":"bot","bot_token_encrypted":"dGVzdC10b2tlbg=="}`),
		Handler: func(_ context.Context, msg channel.InboundMessage) error {
			got = append(got, msg.Text)
			cancel()
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := built.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0] != "hello" {
		t.Fatalf("inline deliveries = %v, want [hello]", got)
	}
}

func TestInboxHoldsFetchedUpdateUntilPersisted(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv := updatesServer(t, `{"ok":true,"result":[{"event_name":"message.text.received","message":{"message_id":"1","from":{"id":"u"},"chat":{"id":"c","chat_type":"PRIVATE"},"text":"first"}},{"event_name":"message.text.received","message":{"message_id":"2","from":{"id":"u"},"chat":{"id":"c","chat_type":"PRIVATE"},"text":"second"}}]}`)
	var attempts []string
	c := &zaloChannel{botID: "bot", api: newBotAPI(srv.URL, "test-token", srv.Client()), logger: slog.Default(), inboxRetryDelay: time.Millisecond,
		handler: func(context.Context, channel.InboundMessage) error {
			t.Error("inbox mode must not dispatch inline")
			return nil
		},
		inbox: fakeInboundInbox(func(_ context.Context, msg channel.InboundMessage) error {
			attempts = append(attempts, msg.Text)
			if len(attempts) < 3 {
				return ErrInboxStorage
			}
			if msg.Text == "second" {
				cancel()
			}
			return nil
		})}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	want := []string{"first", "first", "first", "second"}
	if strings.Join(attempts, ",") != strings.Join(want, ",") {
		t.Fatalf("persist attempts = %v, want %v (no skipping past an unpersisted update)", attempts, want)
	}
}

func TestInboxDropsStaleAndInvalidWithoutRetrying(t *testing.T) {
	for _, refusal := range []error{ErrInboxStale, ErrInboxInvalid} {
		calls := 0
		c := &zaloChannel{logger: slog.Default(), inboxRetryDelay: time.Hour, inbox: fakeInboundInbox(func(context.Context, channel.InboundMessage) error {
			calls++
			return refusal
		})}
		if !c.persistOrDispatch(context.Background(), channel.InboundMessage{EventID: "e"}) || calls != 1 {
			t.Fatalf("%v: continued=%v calls=%d, want single attempt and continue", refusal, calls == 1, calls)
		}
	}
}

func TestInboxHoldStopsOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	c := &zaloChannel{logger: slog.Default(), inboxRetryDelay: time.Hour, inbox: fakeInboundInbox(func(context.Context, channel.InboundMessage) error {
		cancel()
		return errors.New("db down")
	})}
	if c.persistOrDispatch(ctx, channel.InboundMessage{EventID: "e"}) {
		t.Fatal("cancelled hold must stop polling")
	}
}
