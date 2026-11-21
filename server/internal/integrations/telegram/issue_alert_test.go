package telegram

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func alertConfig(botID, token string) json.RawMessage {
	return json.RawMessage(fmt.Sprintf(`{"app_id":%q,"bot_token_encrypted":%q}`, botID, base64.StdEncoding.EncodeToString([]byte(token))))
}

func TestParseIssueAlertChatID(t *testing.T) {
	for _, tc := range []struct {
		value string
		valid bool
	}{
		{"902276034", true}, {"0", false}, {"-100123", false}, {"+1", false}, {"01", false}, {" 1", false}, {"9223372036854775808", false},
	} {
		_, got := ParseIssueAlertChatID(tc.value)
		if got != tc.valid {
			t.Errorf("ParseIssueAlertChatID(%q) valid=%t, want %t", tc.value, got, tc.valid)
		}
	}
}

func TestIssueAlertSender(t *testing.T) {
	const token = "123456:example-secret"
	for _, tc := range []struct {
		name, response, botID, wantKind string
		wantUnknown, wantRetry          bool
	}{
		{"confirmed", `{"ok":true,"result":{"message_id":17,"chat":{"id":902276034,"type":"private"}}}`, "123456", "", false, false},
		{"rate limit", `{"ok":false,"error_code":429,"parameters":{"retry_after":3}}`, "123456", "rate-limited", false, true},
		{"rejected", `{"ok":false,"error_code":403,"description":"sensitive provider text"}`, "123456", "telegram-rejected", false, false},
		{"bad acknowledgement", `{"ok":true,"result":{"message_id":17,"chat":{"id":1,"type":"private"}}}`, "123456", "delivery-unconfirmed", true, false},
		{"malformed response", `bad json`, "123456", "delivery-unconfirmed", true, false},
		{"bot changed", `{"ok":true,"result":{"message_id":17,"chat":{"id":902276034}}}`, "999999", "installation-unavailable", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls++
				if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/sendMessage") {
					t.Errorf("unexpected Telegram request: %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.response))
			}))
			defer server.Close()
			sender := NewIssueAlertSender(func(b []byte) ([]byte, error) { return b, nil })
			sender.apiBase = server.URL
			messageID, err := sender.Send(context.Background(), alertConfig(tc.botID, token), 902276034, "TEST: fixed text")
			if tc.wantKind == "" {
				if err != nil || messageID != 17 || calls != 1 {
					t.Fatalf("messageID=%d err=%v calls=%d", messageID, err, calls)
				}
				return
			}
			var alertErr *IssueAlertError
			if !errors.As(err, &alertErr) || alertErr.Kind != tc.wantKind || alertErr.Unknown != tc.wantUnknown || (alertErr.RetryAfter > 0) != tc.wantRetry {
				t.Fatalf("error=%v, expected kind=%s unknown=%t retry=%t", err, tc.wantKind, tc.wantUnknown, tc.wantRetry)
			}
			if strings.Contains(err.Error(), token) || strings.Contains(err.Error(), "sensitive provider text") {
				t.Fatal("credential or provider text leaked")
			}
			if tc.name == "bot changed" && calls != 0 {
				t.Fatal("sent using bot whose token does not match pinned ID")
			}
			if tc.wantRetry && alertErr.RetryAfter != 3*time.Second {
				t.Fatalf("retryAfter=%s, want 3s", alertErr.RetryAfter)
			}
		})
	}
}
