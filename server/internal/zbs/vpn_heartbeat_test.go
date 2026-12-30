package zbs

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
)

// isolateVPNBeats gives a test its own reports: they are process globals.
func isolateVPNBeats(t *testing.T) {
	reset := func() {
		vpnBeatsMu.Lock()
		defer vpnBeatsMu.Unlock()
		vpnBeats = map[string]vpnBeat{}
	}
	reset()
	t.Cleanup(reset)
}

func TestVPNHeartbeat(t *testing.T) {
	isolateVPNBeats(t)
	dir := t.TempDir()
	sum := sha256.Sum256([]byte("machine-token"))
	data, _ := json.Marshal(map[string]string{hex.EncodeToString(sum[:]): "lab/a"})
	if err := os.WriteFile(filepath.Join(dir, "heartbeat-tokens.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "latest.json")
	t.Setenv("MULTICA_ZBS_VPN_MONITOR_SNAPSHOT", path)
	// Server.Close does not wait for upgraded connections, so wait for them here.
	var serving sync.WaitGroup
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		serving.Add(1)
		defer serving.Done()
		(&Handler{}).VPNHeartbeat(w, r)
	}))
	defer serving.Wait()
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

// Two API instances share nothing but Redis.
func TestVPNHeartbeatAcrossInstances(t *testing.T) {
	url := os.Getenv("REDIS_TEST_URL")
	if url == "" {
		t.Skip("REDIS_TEST_URL not set")
	}
	opts, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(opts)
	isolateVPNBeats(t)
	ShareVPNHeartbeats(rdb)
	t.Cleanup(func() {
		rdb.Del(context.Background(), vpnBeatKey+"lab/remote")
		ShareVPNHeartbeats(nil)
		rdb.Close()
	})
	// Published by the other instance: nothing in this process.
	publishVPNBeat("lab/remote", vpnBeat{up: true, runtime: "ready"})
	snap := &vpnMonitorSnapshot{Targets: []vpnMonitorTarget{{Label: "lab/remote", State: "unmeasured"}}}
	applyVPNHeartbeats(snap, map[string]string{"x": "lab/remote"})
	if got := snap.Targets[0]; got.Signal != "live" || got.State != "connected" || got.Runtime != "ready" {
		t.Fatalf("remote report: %+v", got)
	}
}

func TestParseVPNBeat(t *testing.T) {
	for message, runtime := range map[string]string{"1": "", "1111": "ready", "0110": "stopped", "000?": "missing", "1???": ""} {
		if beat, ok := parseVPNBeat(message); !ok || beat.runtime != runtime {
			t.Fatalf("%q: %v %+v", message, ok, beat)
		}
	}
	if beat, _ := parseVPNBeat("0011"); beat.up || beat.profile == nil || *beat.profile {
		t.Fatalf("no profile: %+v", beat)
	}
	for _, message := range []string{"", "2", "11", "11111", "1x00"} {
		if _, ok := parseVPNBeat(message); ok {
			t.Fatalf("accepted %q", message)
		}
	}
}
