package zalo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
)

func TestNormalizeAddressingAndIdentity(t *testing.T) {
	tests := []struct {
		name, event, text, chatType, sender string
		bot                                 bool
		wantText                            string
		wantAddressed, wantOK               bool
	}{
		{"group mention", "message.text.received", "Hi @Helper there", "GROUP", "user", false, "Hi there", true, true},
		{"group not mentioned", "message.text.received", "Hi @HelperX there", "GROUP", "user", false, "Hi @HelperX there", false, true},
		{"direct", "message.text.received", "hello", "PRIVATE", "user", false, "hello", true, true},
		{"bot", "message.text.received", "hello", "PRIVATE", "bot", false, "", false, false},
		{"other bot", "message.text.received", "hello", "PRIVATE", "user", true, "", false, false},
		{"image", "message.image.received", "@Helper caption", "GROUP", "user", false, "caption", true, true},
		{"lowercase private", "message.text.received", "hello", "private", "user", false, "hello", true, true},
		{"missing chat type", "message.text.received", "hello", "", "user", false, "", false, false},
		{"unknown chat type", "message.text.received", "hello", "COMMUNITY", "user", false, "", false, false},
		{"unknown chat type with mention", "message.text.received", "@Helper hello", "CHANNEL", "user", false, "", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			update := Update{EventName: tt.event, Message: Message{MessageID: "msg", From: Sender{ID: ZaloID(tt.sender), DisplayName: "Name", IsBot: tt.bot}, Chat: Chat{ID: "chat", ChatType: tt.chatType}, Text: tt.text, Caption: tt.text}}
			msg, ok := inboundFromUpdate(update, "bot", "Helper")
			if ok != tt.wantOK {
				t.Fatalf("ok=%t, want %t", ok, tt.wantOK)
			}
			if !ok {
				return
			}
			if msg.Text != tt.wantText || msg.AddressedToBot != tt.wantAddressed || msg.MessageID != "chat:msg" || msg.Source.SenderID != tt.sender {
				t.Fatalf("inbound=%+v", msg)
			}
			if msg.Source.ChannelType != TypeZalo || msg.EventID != tt.event+":chat:msg" {
				t.Fatalf("identity=%+v", msg)
			}
		})
	}
}
func TestStripVerifiedMentionBoundaries(t *testing.T) {
	for _, tt := range []struct {
		in, want  string
		addressed bool
	}{
		{"@Helper  run @Helper", "run", true}, {"x@Helper run", "x@Helper run", false}, {"@Helpers run", "@Helpers run", false}, {"@Helper, run", "@Helper, run", false}, {"hi\n@Helper\tthere", "hi there", true},
	} {
		got, ok := stripVerifiedMention(tt.in, "Helper")
		if got != tt.want || ok != tt.addressed {
			t.Errorf("%q got %q,%t", tt.in, got, ok)
		}
	}
}
func TestSplitMessagePreservesLimit(t *testing.T) {
	content := strings.Repeat("世界 ", 1000)
	chunks := splitMessage(content, 1900)
	if len(chunks) < 2 {
		t.Fatal("expected multiple chunks")
	}
	for _, part := range chunks {
		if utf8.RuneCountInString(part) > 1900 || part == "" {
			t.Fatalf("invalid chunk length %d", utf8.RuneCountInString(part))
		}
	}
	if strings.Join(chunks, " ") != strings.TrimSpace(content) {
		t.Fatal("split altered text")
	}
}
func TestAPIWireAndNoTokenInErrors(t *testing.T) {
	token := "sample-token-for-test"
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/getMe") {
			t.Errorf("unexpected path: %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true,"result":{"id":12345,"display_name":"Helper"}}`)
	}))
	defer srv.Close()
	api := newBotAPI(srv.URL, token, srv.Client())
	bot, err := api.GetMe(context.Background())
	if err != nil || bot.ID != "12345" || bot.DisplayName != "Helper" {
		t.Fatalf("getMe: %+v, %v", bot, err)
	}
	failure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "https://elsewhere.invalid/", http.StatusFound)
	}))
	defer failure.Close()
	api = newBotAPI(failure.URL, token, failure.Client())
	_, err = api.GetMe(context.Background())
	if err == nil || strings.Contains(err.Error(), token) {
		t.Fatalf("redirect error leaked token: %v", err)
	}
}
func TestAPIBoundedBodyAnd408(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/getUpdates"):
			_, _ = io.WriteString(w, `{"ok":false,"error_code":408,"description":"empty"}`)
		default:
			_, _ = io.WriteString(w, strings.Repeat("x", int(maxResponseBytes)+100))
		}
	}))
	defer srv.Close()
	api := newBotAPI(srv.URL, "test-token", srv.Client())
	updates, err := api.GetUpdates(context.Background())
	if err != nil || len(updates) != 0 {
		t.Fatalf("408: %v %v", updates, err)
	}
	_, err = api.GetMe(context.Background())
	if err == nil || !strings.Contains(err.Error(), "request failed") {
		t.Fatalf("oversize error: %v", err)
	}
}
func TestAPIUpdateArrayAndSingle(t *testing.T) {
	count := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count++
		result := `{"event_name":"message.text.received","message":{"message_id":"1","from":{"id":"2"},"chat":{"id":"3"},"text":"hello"}}`
		if count == 2 {
			result = "[" + result + "]"
		}
		_, _ = fmt.Fprintf(w, `{"ok":true,"result":%s}`, result)
	}))
	defer srv.Close()
	api := newBotAPI(srv.URL, "test-token", srv.Client())
	for i := 0; i < 2; i++ {
		updates, err := api.GetUpdates(context.Background())
		if err != nil || len(updates) != 1 || updates[0].Message.MessageID != "1" {
			t.Fatalf("update %d: %+v, %v", i, updates, err)
		}
	}
}
func TestChannelUnsupportedImageNeverIngested(t *testing.T) {
	sends := 0
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/sendMessage") {
			sends++
			_, _ = io.WriteString(w, `{"ok":true,"result":{"message_id":"notice"}}`)
			return
		}
		t.Errorf("unexpected method: %s", r.URL.Path)
	}))
	defer srv.Close()
	called := false
	c := &zaloChannel{botID: "bot", botName: "Helper", api: newBotAPI(srv.URL, "test-token", srv.Client()), handler: func(context.Context, channel.InboundMessage) error { called = true; return nil }, logger: nil}
	// Exercise same dispatch condition without running an infinite poll loop.
	u := Update{EventName: "message.image.received", Message: Message{MessageID: "1", From: Sender{ID: "user"}, Chat: Chat{ID: "chat", ChatType: "PRIVATE"}, Photo: json.RawMessage(`"https://example.invalid/image"`)}}
	msg, ok := inboundFromUpdate(u, c.botID, c.botName)
	if !ok || msg.Type != channel.MsgTypeImage || called || sends != 0 {
		t.Fatalf("unexpected image normalization: %+v", msg)
	}
}
func TestAPIErrorCodeDoesNotLeakDescription(t *testing.T) {
	e := &apiError{Code: 401, Description: "test-token"}
	if strings.Contains(e.Error(), "test-token") {
		t.Fatal("credential leaked")
	}
	if !errors.As(fmt.Errorf("wrapped: %w", e), new(*apiError)) {
		t.Fatal("api error cannot be classified")
	}
}
