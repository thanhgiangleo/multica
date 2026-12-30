package zbs

import (
	"context"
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
	"github.com/redis/go-redis/v9"
)

// A machine reports every five seconds; three missed reports mean the signal is lost.
const (
	vpnHeartbeatLost    = 16 * time.Second
	vpnHeartbeatPerTick = 30
)

type vpnBeat struct {
	up bool
	// Setup facts, absent from agents that only report the tunnel.
	profile *bool
	runtime string
	at      time.Time
	conn    *websocket.Conn
}

var (
	vpnBeatsMu sync.Mutex
	vpnBeats   = map[string]vpnBeat{}
	// Set when several API instances run: each machine reports to one of them,
	// so every instance must see the others' reports.
	vpnShared redis.UniversalClient
	// Machines are not browsers: any Origin header is refused.
	vpnUpgrader = websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return r.Header.Get("Origin") == "" }}
)

const vpnBeatKey = "zbs:vpnbeat:"

// ShareVPNHeartbeats publishes reports through Redis. Call once at startup.
func ShareVPNHeartbeats(rdb redis.UniversalClient) { vpnShared = rdb }

type sharedBeat struct {
	Up      bool   `json:"up"`
	Profile *bool  `json:"profile,omitempty"`
	Runtime string `json:"runtime,omitempty"`
}

// publishVPNBeat lets the key expire when the machine falls silent.
func publishVPNBeat(label string, beat vpnBeat) {
	if vpnShared == nil {
		return
	}
	data, err := json.Marshal(sharedBeat{beat.up, beat.profile, beat.runtime})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	// A failed write leaves the previous report until it expires.
	_ = vpnShared.Set(ctx, vpnBeatKey+label, data, vpnHeartbeatLost).Err()
}

// currentVPNBeats returns the fresh reports, from Redis when shared and from
// this process for anything Redis does not answer.
func currentVPNBeats(labels []string) map[string]vpnBeat {
	beats := map[string]vpnBeat{}
	vpnBeatsMu.Lock()
	for _, label := range labels {
		if beat := vpnBeats[label]; !beat.at.IsZero() && time.Since(beat.at) <= vpnHeartbeatLost {
			beats[label] = beat
		}
	}
	vpnBeatsMu.Unlock()
	if vpnShared == nil || len(labels) == 0 {
		return beats
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	pipe := vpnShared.Pipeline()
	gets := make([]*redis.StringCmd, len(labels))
	for i, label := range labels {
		gets[i] = pipe.Get(ctx, vpnBeatKey+label)
	}
	// Missing keys make Exec report redis.Nil; each result is checked below.
	_, _ = pipe.Exec(ctx)
	for i, label := range labels {
		var shared sharedBeat
		if data, err := gets[i].Bytes(); err == nil && json.Unmarshal(data, &shared) == nil {
			beats[label] = vpnBeat{up: shared.Up, profile: shared.Profile, runtime: shared.Runtime, at: time.Now()}
		}
	}
	return beats
}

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

// parseVPNBeat reads "1" (VPN up) or "0", optionally followed by three flags,
// each "0", "1" or "?": has a VPN profile, runtime logged in, runtime running.
func parseVPNBeat(message string) (vpnBeat, bool) {
	if (len(message) != 1 && len(message) != 4) || (message[0] != '0' && message[0] != '1') ||
		strings.Trim(message[1:], "01?") != "" {
		return vpnBeat{}, false
	}
	beat := vpnBeat{up: message[0] == '1'}
	if len(message) == 1 {
		return beat, true
	}
	if message[1] != '?' {
		profile := message[1] == '1'
		beat.profile = &profile
	}
	switch login, running := message[2], message[3]; {
	case login == '0':
		beat.runtime = "missing"
	case login == '1' && running == '1':
		beat.runtime = "ready"
	case login == '1' && running == '0':
		beat.runtime = "stopped"
	}
	return beat, true
}

// VPNHeartbeat accepts one machine's WebSocket. See parseVPNBeat for messages.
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
		if err != nil {
			return
		}
		report, ok := parseVPNBeat(string(message))
		if !ok {
			return
		}
		if time.Since(window) > 5*time.Second {
			window, count = time.Now(), 0
		}
		if count++; count > vpnHeartbeatPerTick {
			return
		}
		vpnBeatsMu.Lock()
		current := vpnBeats[label].conn == conn
		if current {
			report.at, report.conn = time.Now(), conn
			vpnBeats[label] = report
		}
		vpnBeatsMu.Unlock()
		if current {
			publishVPNBeat(label, report)
		}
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
	labels := []string{}
	for _, target := range snap.Targets {
		if enrolled[target.Label] {
			labels = append(labels, target.Label)
		}
	}
	beats := currentVPNBeats(labels)
	for i := range snap.Targets {
		target := &snap.Targets[i]
		if !enrolled[target.Label] {
			continue
		}
		beat, fresh := beats[target.Label]
		switch {
		case !fresh:
			target.Signal, target.State = "lost", "unmeasured"
		case beat.up:
			target.Signal, target.State = "live", "connected"
		default:
			target.Signal, target.State = "live", "disconnected"
		}
		// A live report is newer than the collected facts; a silent one keeps them.
		if target.Signal == "live" {
			if beat.profile != nil {
				target.VPNProfile = beat.profile
			}
			if beat.runtime != "" {
				target.Runtime = beat.runtime
			}
		}
	}
}
