package telegram

import (
	"context"
	"encoding/json"
	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGuestPairCommandRecognition(t *testing.T) {
	code := strings.Repeat("a", 43)
	for _, tc := range []struct {
		text      string
		want      string
		intercept bool
	}{
		{"/start " + code, code, true},
		{"/pair " + code, code, true},
		{"/start@multicabot " + code, code, true},
		{"/pair bogus", "", true},
		{"/start pair", "", false},
		{"hello /pair " + code, "", false},
		{"/pair " + code + " trailing", "", true},
	} {
		got, intercepted := guestPairCommand(tc.text, "multicabot")
		if got != tc.want || intercepted != tc.intercept {
			t.Errorf("command classification mismatch: text=%q intercepted=%v", tc.text[:min(len(tc.text), 12)], intercepted)
		}
	}
}

func TestGuestPairCommandNeverReachesEngineOrRecentContext(t *testing.T) {
	code := strings.Repeat("z", 43)
	sends := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sends++
		var body sendMessageParams
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if strings.Contains(body.Text, code) {
			t.Error("invitation code appeared in reply")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":1,"chat":{"id":42,"type":"private"}}}`))
	}))
	defer srv.Close()
	handled := 0
	c := &telegramChannel{botID: 1, botUsername: "bot", api: newBotAPI(srv.URL, "test-token", srv.Client()),
		recent: newRecentContextBuffer(4), handler: func(context.Context, channel.InboundMessage) error { handled++; return nil }}
	for _, kind := range []string{"private", "group"} {
		update := Update{Message: &Message{From: &User{ID: 7}, Chat: Chat{ID: 42, Type: kind}, Text: "/start " + code}}
		if err := c.dispatch(context.Background(), update); err != nil {
			t.Fatal(err)
		}
	}
	if handled != 0 || sends != 1 {
		t.Fatalf("pair command reached engine or replied in group: handled=%d sends=%d", handled, sends)
	}
}

func TestGuestInviteCodeShape(t *testing.T) {
	code, err := randomBindingToken(32)
	if err != nil {
		t.Fatal(err)
	}
	if !validGuestCode(code) || len(code) != 43 {
		t.Fatalf("generated code has wrong shape: %d", len(code))
	}
	if validGuestCode("short") || validGuestCode(strings.Repeat("?", 43)) {
		t.Fatal("invalid code accepted")
	}
	if hashBindingToken(code) == code {
		t.Fatal("raw code persisted")
	}
}

func TestGuestPairAttemptDetectionAnywhereInLine(t *testing.T) {
	code := strings.Repeat("Ab3_", 10) + "xyz"
	for _, tc := range []struct {
		name    string
		text    string
		attempt bool
	}{
		{"exact pair", "/pair " + code, true},
		{"exact start", "/start " + code, true},
		{"mention prefix", "@my_bot /pair " + code, true},
		{"prose prefix", "please /pair " + code, true},
		{"other bot suffix", "hey /pair@other_bot " + code, true},
		{"malformed pair", "@my_bot /pair abc", true},
		{"malformed mid-sentence pair", "please /pair short-code", true},
		{"truncated start mid-sentence", "try /start " + code[:20], true},
		{"leading malformed start", "@my_bot /start hello", true},
		{"start pair with trailing", "/start pair " + code, true},
		{"quoted command punctuation", `he said "/pair ` + code + `"`, true},
		{"deep link", "join via https://t.me/my_bot?start=" + code, true},
		{"deep link malformed", "https://t.me/my_bot?start=abc", true},
		{"bare start", "/start", false},
		{"bare pair", "/pair", false},
		{"start pair member link", "/start pair", false},
		{"mention start pair", "@my_bot /start pair", false},
		{"start pair deep link", "https://t.me/my_bot?start=pair", false},
		{"prose start", "type /start to begin", false},
		{"plain chat", "deploy is failing on staging", false},
		{"non telegram start param", "see https://example.com/?start=10", false},
	} {
		if got := isGuestPairAttempt(tc.text); got != tc.attempt {
			t.Errorf("%s: attempt=%v want %v", tc.name, got, tc.attempt)
		}
	}
}

func TestRedactGuestPairSecrets(t *testing.T) {
	code := strings.Repeat("Q", 43)
	for _, text := range []string{
		"/pair " + code,
		"/start " + code,
		"@my_bot please /pair " + code + " thanks",
		"/pair@other_bot " + code,
		"/start pair " + code,
		"open https://t.me/my_bot?start=" + code,
		"/pair " + code[:30],
	} {
		got := redactGuestPairSecrets(text)
		if strings.Contains(got, code[:16]) || !strings.Contains(got, guestPairRedaction) {
			t.Errorf("secret not redacted: %q", got)
		}
	}
	if got := redactGuestPairSecrets("@my_bot please /pair " + code + " thanks"); got != "@my_bot please /pair [redacted] thanks" {
		t.Errorf("redaction must keep surrounding text: %q", got)
	}
	for _, text := range []string{"/start", "/start pair", "hello world", "https://t.me/my_bot?start=pair"} {
		if got := redactGuestPairSecrets(text); got != text {
			t.Errorf("benign text changed: %q -> %q", text, got)
		}
	}
}

// pairTestChannel records every outbound sendMessage and every engine call.
func pairTestChannel(t *testing.T, code string) (*telegramChannel, *[]sendMessageParams, *[]channel.InboundMessage) {
	t.Helper()
	var sends []sendMessageParams
	var handled []channel.InboundMessage
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body sendMessageParams
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		if code != "" && strings.Contains(body.Text, code) {
			t.Error("invitation code appeared in reply")
		}
		sends = append(sends, body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":1,"chat":{"id":42,"type":"private"}}}`))
	}))
	t.Cleanup(srv.Close)
	c := &telegramChannel{botID: 999, botUsername: "my_bot", api: newBotAPI(srv.URL, "test-token", srv.Client()),
		logger: testLogger(), recent: newRecentContextBuffer(DefaultRecentContextSize),
		handler: func(_ context.Context, msg channel.InboundMessage) error { handled = append(handled, msg); return nil }}
	return c, &sends, &handled
}

func TestGroupPairAttemptsAreSwallowedSilently(t *testing.T) {
	code := strings.Repeat("k", 43)
	c, sends, handled := pairTestChannel(t, code)
	ada := &User{ID: 111, FirstName: "Ada"}
	ctx := context.Background()
	attempts := []string{
		"@my_bot /pair " + code,
		"please /pair " + code,
		"@my_bot /start " + code,
		"/pair@my_bot " + code,
		"@my_bot /pair not-a-real-code",
		"https://t.me/my_bot?start=" + code,
	}
	for i, text := range attempts {
		if err := c.dispatch(ctx, groupUpdate(int64(i+1), ada, text, nil, 0)); err != nil {
			t.Fatal(err)
		}
	}
	// A caption carries the secret just as well as text.
	photo := &Message{MessageID: 50, From: ada, Chat: Chat{ID: -100200, Type: "supergroup"},
		Caption: "@my_bot /pair " + code, Photo: []PhotoSize{{FileID: "p"}}}
	if err := c.dispatch(ctx, Update{UpdateID: 50, Message: photo}); err != nil {
		t.Fatal(err)
	}
	if len(*handled) != 0 || len(*sends) != 0 {
		t.Fatalf("group pair attempt reached engine or got a reply: handled=%d sends=%d", len(*handled), len(*sends))
	}
	if err := c.dispatch(ctx, groupUpdate(100, ada, "@my_bot what now?", nil, 0)); err != nil {
		t.Fatal(err)
	}
	if len(*handled) != 1 {
		t.Fatalf("addressed follow-up not dispatched: %d", len(*handled))
	}
	if text := (*handled)[0].Text; strings.Contains(text, code) || strings.Contains(text, "not-a-real-code") || strings.Contains(text, "recent_context") {
		t.Fatalf("pair attempt leaked into recent context: %q", text)
	}
}

func TestPrivatePairAttemptsAnswerWithoutReachingEngine(t *testing.T) {
	code := strings.Repeat("m", 43)
	c, sends, handled := pairTestChannel(t, code)
	ctx := context.Background()
	for i, text := range []string{"@my_bot /pair " + code, "please /pair " + code, "/pair nope", "/start " + code} {
		u := Update{UpdateID: int64(i + 1), Message: &Message{MessageID: int64(i + 1), From: &User{ID: 7}, Chat: Chat{ID: 42, Type: "private"}, Text: text}}
		if err := c.dispatch(ctx, u); err != nil {
			t.Fatal(err)
		}
	}
	if len(*handled) != 0 || len(*sends) != 4 {
		t.Fatalf("private attempts: handled=%d sends=%d", len(*handled), len(*sends))
	}
	for _, s := range *sends {
		if s.Text != guestPairInvalidText {
			t.Fatalf("without a guest service every attempt is invalid, got %q", s.Text)
		}
	}
}

func TestBareStartAndMemberLinkStillReachEngine(t *testing.T) {
	c, sends, handled := pairTestChannel(t, "")
	ctx := context.Background()
	for i, text := range []string{"/start", "/start pair"} {
		u := Update{UpdateID: int64(i + 1), Message: &Message{MessageID: int64(i + 1), From: &User{ID: 7}, Chat: Chat{ID: 42, Type: "private"}, Text: text}}
		if err := c.dispatch(ctx, u); err != nil {
			t.Fatal(err)
		}
	}
	if len(*handled) != 2 || len(*sends) != 0 {
		t.Fatalf("bare /start or member link swallowed: handled=%d sends=%d", len(*handled), len(*sends))
	}
	if (*handled)[1].CommandText != "/start pair" {
		t.Fatalf("member link command text = %q", (*handled)[1].CommandText)
	}
}

func TestQuotedPairCodeIsRedactedFromSelectedContext(t *testing.T) {
	code := strings.Repeat("r", 43)
	c, _, handled := pairTestChannel(t, code)
	ctx := context.Background()
	ada := &User{ID: 111, FirstName: "Ada"}
	bob := &User{ID: 222, FirstName: "Bob"}
	for i, quotedText := range []string{"/pair " + code, "@my_bot please /start " + code, "/pair " + code[:25], "https://t.me/my_bot?start=" + code} {
		quoted := &Message{MessageID: int64(10 + i), From: bob, Chat: Chat{ID: -100200, Type: "supergroup"}, Text: quotedText}
		if err := c.dispatch(ctx, groupUpdate(int64(20+i), ada, "@my_bot what did Bob mean?", quoted, 0)); err != nil {
			t.Fatal(err)
		}
	}
	// A quoted caption is selected context too.
	quotedPhoto := &Message{MessageID: 30, From: bob, Chat: Chat{ID: -100200, Type: "supergroup"},
		Caption: "/pair " + code, Photo: []PhotoSize{{FileID: "p"}}}
	if err := c.dispatch(ctx, groupUpdate(31, ada, "@my_bot look", quotedPhoto, 0)); err != nil {
		t.Fatal(err)
	}
	if len(*handled) != 5 {
		t.Fatalf("quoted replies not dispatched: %d", len(*handled))
	}
	for _, msg := range *handled {
		if !strings.Contains(msg.Text, "<quoted_message ") || !strings.Contains(msg.Text, guestPairRedaction) {
			t.Fatalf("quote missing or not redacted: %q", msg.Text)
		}
		if strings.Contains(msg.Text, code[:16]) {
			t.Fatalf("quoted pair code reached agent context: %q", msg.Text)
		}
	}
	// Selected-context quotes never land in the window either.
	for _, entry := range c.recent.Snapshot(-100200, 0) {
		if strings.Contains(entry.Text, code[:16]) {
			t.Fatalf("pair code in recent buffer: %q", entry.Text)
		}
	}
}

func TestPrivateQuotedPairCodeIsRedacted(t *testing.T) {
	code := strings.Repeat("p", 43)
	quoted := &Message{MessageID: 1, From: &User{ID: 7}, Chat: Chat{ID: 42, Type: "private"},
		Caption: "/start " + code, Document: &FileRef{FileID: "f", FileName: "a.txt"}}
	msg, ok := inboundFromUpdate(Update{UpdateID: 2, Message: &Message{MessageID: 2, From: &User{ID: 7},
		Chat: Chat{ID: 42, Type: "private"}, Text: "what is this?", ReplyToMessage: quoted}}, 999, "my_bot")
	if !ok || !msg.HasSelectedContext {
		t.Fatalf("quoted file reply not selected context: %+v", msg)
	}
	if strings.Contains(msg.Text, code) || !strings.Contains(msg.Text, "[File: a.txt]\n/start "+guestPairRedaction) {
		t.Fatalf("quoted caption not redacted: %q", msg.Text)
	}
}

func TestInboundTranslatorRejectsPairAttempts(t *testing.T) {
	if _, ok := inboundFromUpdate(Update{UpdateID: 1, Message: &Message{MessageID: 1, From: &User{ID: 7},
		Chat: Chat{ID: -1, Type: "supergroup"}, Text: "@my_bot please /pair " + strings.Repeat("x", 43)}}, 999, "my_bot"); ok {
		t.Fatal("translator accepted a pair attempt")
	}
}
