package zbs

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestVPNHeartbeat(t *testing.T) {
	dir := t.TempDir()
	sum := sha256.Sum256([]byte("machine-token"))
	data, _ := json.Marshal(map[string]string{hex.EncodeToString(sum[:]): "lab/a"})
	if err := os.WriteFile(filepath.Join(dir, "heartbeat-tokens.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "latest.json")
	t.Setenv("MULTICA_ZBS_VPN_MONITOR_SNAPSHOT", path)
	srv := httptest.NewServer(http.HandlerFunc((&Handler{}).VPNHeartbeat))
	defer srv.Close()
	url := "ws" + strings.TrimPrefix(srv.URL, "http")
	for _, header := range []http.Header{{}, {"Authorization": {"Bearer wrong"}},
		{"Authorization": {"Bearer machine-token"}, "Origin": {"https://example.invalid"}}} {
		if c, _, err := websocket.DefaultDialer.Dial(url, header); err == nil {
			c.Close()
			t.Fatalf("accepted %v", header)
		}
	}
	read := func() vpnMonitorTarget {
		snap := &vpnMonitorSnapshot{Targets: []vpnMonitorTarget{{Label: "lab/a", State: "connected"}}}
		applyVPNHeartbeats(snap, vpnHeartbeatTokens(path))
		return snap.Targets[0]
	}
	if got := read(); got.Signal != "lost" || got.State != "unmeasured" {
		t.Fatalf("silent reporter: %+v", got)
	}
	c, _, err := websocket.DefaultDialer.Dial(url, http.Header{"Authorization": {"Bearer machine-token"}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for message, want := range map[string]string{"0": "disconnected", "1": "connected"} {
		if err := c.WriteMessage(websocket.TextMessage, []byte(message)); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for read().State != want {
			if time.Now().After(deadline) {
				t.Fatalf("state never became %s: %+v", want, read())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
}
