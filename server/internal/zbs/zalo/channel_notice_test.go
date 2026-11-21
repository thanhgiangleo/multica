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

	"github.com/multica-ai/multica/server/internal/integrations/channel"
)

func TestRecentSetSuppressesReplayedNoticeAndAllowsFailedNoticeRetry(t *testing.T) {
	s := newRecentSet(2)
	if !s.add("event-1") || s.add("event-1") {
		t.Fatal("a replayed event must not be notified twice")
	}
	s.remove("event-1")
	if !s.add("event-1") {
		t.Fatal("a failed notice must be retryable")
	}
	s.add("event-2")
	s.add("event-3")
	if !s.add("event-1") {
		t.Fatal("old entries must expire from the bounded set")
	}
}

func TestPollContinuesAfterFailedDispatchInSameBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/getUpdates") {
			t.Errorf("unexpected method: %s", r.URL.Path)
		}
		_, _ = io.WriteString(w, `{"ok":true,"result":[{"event_name":"message.text.received","message":{"message_id":"1","from":{"id":"user"},"chat":{"id":"chat","chat_type":"PRIVATE"},"text":"first"}},{"event_name":"message.text.received","message":{"message_id":"2","from":{"id":"user"},"chat":{"id":"chat","chat_type":"PRIVATE"},"text":"second"}}]}`)
	}))
	defer srv.Close()
	c := &zaloChannel{botID: "bot", api: newBotAPI(srv.URL, "test-token", srv.Client()), logger: slog.Default(), dispatchRetryDelays: []time.Duration{}, handler: func(_ context.Context, msg channel.InboundMessage) error {
		calls++
		if calls == 1 {
			return errors.New("temporary dispatch failure")
		}
		if msg.Text != "second" {
			t.Errorf("second message = %q", msg.Text)
		}
		cancel()
		return nil
	}}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("dispatch calls = %d, want 2", calls)
	}
}

func TestImageNoticeOnlyForAuthorizedSender(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sends := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/getUpdates"):
			_, _ = io.WriteString(w, `{"ok":true,"result":[{"event_name":"message.image.received","message":{"message_id":"1","from":{"id":"unbound"},"chat":{"id":"chat","chat_type":"PRIVATE"}}},{"event_name":"message.image.received","message":{"message_id":"2","from":{"id":"bound"},"chat":{"id":"chat","chat_type":"PRIVATE"}}},{"event_name":"message.text.received","message":{"message_id":"3","from":{"id":"bound"},"chat":{"id":"chat","chat_type":"PRIVATE"},"text":"stop"}}]}`)
		case strings.HasSuffix(r.URL.Path, "/sendMessage"):
			sends++
			_, _ = io.WriteString(w, `{"ok":true,"result":{"message_id":"notice"}}`)
		default:
			t.Errorf("unexpected method: %s", r.URL.Path)
		}
	}))
	defer srv.Close()
	c := &zaloChannel{botID: "bot", api: newBotAPI(srv.URL, "test-token", srv.Client()), logger: slog.Default(), noticed: newRecentSet(2),
		noticeAllowed: func(_ context.Context, msg channel.InboundMessage) (bool, error) {
			return msg.Source.SenderID == "bound", nil
		},
		handler: func(context.Context, channel.InboundMessage) error { cancel(); return nil },
	}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if sends != 1 {
		t.Fatalf("unsupported notices = %d, want one for bound sender only", sends)
	}
}

func TestDispatchRetriesTransientFailureThenDelivers(t *testing.T) {
	var seen []string
	c := &zaloChannel{logger: slog.Default(), dispatchRetryDelays: []time.Duration{time.Millisecond, time.Millisecond}, handler: func(_ context.Context, msg channel.InboundMessage) error {
		seen = append(seen, msg.MessageID)
		if len(seen) < 3 {
			return errors.New("temporary dispatch failure")
		}
		return nil
	}}
	if !c.dispatch(context.Background(), channel.InboundMessage{EventID: "e", MessageID: "chat:1"}) {
		t.Fatal("dispatch reported cancellation")
	}
	if len(seen) != 3 || seen[0] != "chat:1" || seen[2] != "chat:1" {
		t.Fatalf("attempts = %v, want three attempts with the same message id", seen)
	}
}

func TestDispatchGivesUpAfterBoundedRetries(t *testing.T) {
	calls := 0
	c := &zaloChannel{logger: slog.Default(), dispatchRetryDelays: []time.Duration{time.Millisecond}, handler: func(context.Context, channel.InboundMessage) error {
		calls++
		return errors.New("persistent failure")
	}}
	if !c.dispatch(context.Background(), channel.InboundMessage{EventID: "e"}) {
		t.Fatal("give-up must let polling continue")
	}
	if calls != 2 {
		t.Fatalf("calls = %d, want 2", calls)
	}
}

func TestDispatchStopsRetryingOnCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	c := &zaloChannel{logger: slog.Default(), dispatchRetryDelays: []time.Duration{time.Hour}, handler: func(context.Context, channel.InboundMessage) error {
		calls++
		cancel()
		return errors.New("failure during shutdown")
	}}
	if c.dispatch(ctx, channel.InboundMessage{EventID: "e"}) {
		t.Fatal("cancelled dispatch must stop polling")
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}
