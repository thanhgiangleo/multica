package zbs

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// A machine reports every five seconds; three missed reports mean the signal is lost.
const (
	vpnHeartbeatLost    = 16 * time.Second
	vpnHeartbeatPerTick = 30
)

type vpnBeat struct {
	up   bool
	at   time.Time
	conn *websocket.Conn
}

var (
	vpnBeatsMu sync.Mutex
	vpnBeats   = map[string]vpnBeat{}
	// Machines are not browsers: any Origin header is refused.
	vpnUpgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == "" }}
)

// vpnHeartbeatTokens maps the SHA-256 of each machine's token to its target label.
// The file sits beside the snapshot and is re-read so machines can be added live.
func vpnHeartbeatTokens(snapshot string) map[string]string {
	tokens := map[string]string{}
	if !filepath.IsAbs(snapshot) {
		return tokens
	}
	data, err := os.ReadFile(filepath.Join(filepath.Dir(snapshot), "heartbeat-tokens.json"))
	if err != nil || json.Unmarshal(data, &tokens) != nil {
		return map[string]string{}
	}
	return tokens
}

// VPNHeartbeat accepts one machine's WebSocket. Each message is "1" (VPN up) or "0".
func (h *Handler) VPNHeartbeat(w http.ResponseWriter, r *http.Request) {
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	sum := sha256.Sum256([]byte(token))
	label := vpnHeartbeatTokens(os.Getenv("MULTICA_ZBS_VPN_MONITOR_SNAPSHOT"))[hex.EncodeToString(sum[:])]
	if !ok || label == "" {
		http.NotFound(w, r)
		return
	}
	conn, err := vpnUpgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetReadLimit(8)

	// One connection per machine: a newer one replaces the older.
	vpnBeatsMu.Lock()
	beat := vpnBeats[label]
	if beat.conn != nil {
		beat.conn.Close()
	}
	beat.conn = conn
	vpnBeats[label] = beat
	vpnBeatsMu.Unlock()

	window, count := time.Now(), 0
	for {
		if conn.SetReadDeadline(time.Now().Add(vpnHeartbeatLost)) != nil {
			return
		}
		_, message, err := conn.ReadMessage()
		if err != nil || (string(message) != "0" && string(message) != "1") {
			return
		}
		if time.Since(window) > 5*time.Second {
			window, count = time.Now(), 0
		}
		if count++; count > vpnHeartbeatPerTick {
			return
		}
		vpnBeatsMu.Lock()
		if vpnBeats[label].conn == conn {
			vpnBeats[label] = vpnBeat{up: string(message) == "1", at: time.Now(), conn: conn}
		}
		vpnBeatsMu.Unlock()
	}
}

// applyVPNHeartbeats replaces the five-minute scan for machines that report
// themselves. A silent reporter is shown as lost, never as its old state.
func applyVPNHeartbeats(snap *vpnMonitorSnapshot, tokens map[string]string) {
	if snap == nil {
		return
	}
	enrolled := map[string]bool{}
	for _, label := range tokens {
		enrolled[label] = true
	}
	vpnBeatsMu.Lock()
	defer vpnBeatsMu.Unlock()
	for i := range snap.Targets {
		target := &snap.Targets[i]
		if !enrolled[target.Label] {
			continue
		}
		beat := vpnBeats[target.Label]
		switch {
		case beat.at.IsZero() || time.Since(beat.at) > vpnHeartbeatLost:
			target.Signal, target.State = "lost", "unmeasured"
		case beat.up:
			target.Signal, target.State = "live", "connected"
		default:
			target.Signal, target.State = "live", "disconnected"
		}
	}
}
