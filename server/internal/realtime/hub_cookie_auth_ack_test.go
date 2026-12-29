package realtime

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/multica-ai/multica/server/internal/auth"
)

// A client still holding a stored token sends an auth frame and waits for
// auth_ack, even when the session cookie already authenticated the upgrade.
func TestHandleWebSocket_CookieAuthAnswersAuthFrame(t *testing.T) {
	_, srv := newTestHub(t)
	defer srv.Close()

	header := http.Header{}
	header.Set("Cookie", (&http.Cookie{Name: auth.AuthCookieName, Value: makeTestTokenForUser(t, testUserID, "")}).String())
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws?workspace_id=" + testWorkspaceID
	conn, _, err := websocket.DefaultDialer.Dial(url, header)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if err := conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"auth","payload":{"token":"stored"}}`)); err != nil {
		t.Fatal(err)
	}
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, raw, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("no auth_ack for a cookie-authenticated socket: %v", err)
	}
	if !strings.Contains(string(raw), `"auth_ack"`) {
		t.Fatalf("first frame = %s, want auth_ack", raw)
	}
}
