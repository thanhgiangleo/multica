// Package terminal bridges a browser WebSocket to an interactive SSH shell on
// one operator-configured host. Authorization (workspace owner, human actor)
// is enforced by the HTTP route that mints a ticket; the WebSocket itself is
// authenticated only by that short-lived single-use ticket.
package terminal

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"golang.org/x/crypto/ssh"
	"golang.org/x/crypto/ssh/knownhosts"
)

const (
	ticketTTL   = 30 * time.Second
	maxInbound  = 64 * 1024
	dialTimeout = 10 * time.Second
	pingPeriod  = 30 * time.Second
	pongWait    = 90 * time.Second

	defaultMaxSession  = 2 * time.Hour
	defaultIdleTimeout = 15 * time.Minute
)

// Config describes the single SSH target. The zero value is "not configured".
type Config struct {
	Addr       string // host:port
	User       string
	KeyFile    string // private key path, never logged
	KnownHosts string // known_hosts path; host key checking is mandatory
	Label      string // display name, e.g. "zbs2"
	// Command runs instead of the login shell when set, e.g.
	// "tmux new-session -A -s multica" so work survives a reconnect.
	Command string
	// MaxSession caps one session's lifetime; IdleTimeout closes a session with
	// no keystrokes. Zero selects the default; a negative value disables it.
	MaxSession  time.Duration
	IdleTimeout time.Duration
}

func envDuration(name string, def time.Duration) time.Duration {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def
	}
	if v == "0" || v == "off" {
		return -1
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return def
	}
	return d
}

func (c Config) maxSession() time.Duration  { return limit(c.MaxSession, defaultMaxSession) }
func (c Config) idleTimeout() time.Duration { return limit(c.IdleTimeout, defaultIdleTimeout) }

// limit returns 0 (no limit) for a negative value and def for zero.
func limit(v, def time.Duration) time.Duration {
	switch {
	case v < 0:
		return 0
	case v == 0:
		return def
	}
	return v
}

// ConfigFromEnv reads TERMINAL_SSH_{ADDR,USER,KEY_FILE,KNOWN_HOSTS,LABEL}.
func ConfigFromEnv() Config {
	return Config{
		Addr:       strings.TrimSpace(os.Getenv("TERMINAL_SSH_ADDR")),
		User:       strings.TrimSpace(os.Getenv("TERMINAL_SSH_USER")),
		KeyFile:    strings.TrimSpace(os.Getenv("TERMINAL_SSH_KEY_FILE")),
		KnownHosts: strings.TrimSpace(os.Getenv("TERMINAL_SSH_KNOWN_HOSTS")),
		Label:      strings.TrimSpace(os.Getenv("TERMINAL_SSH_LABEL")),
		Command:    strings.TrimSpace(os.Getenv("TERMINAL_SSH_COMMAND")),

		MaxSession:  envDuration("TERMINAL_MAX_SESSION", 0),
		IdleTimeout: envDuration("TERMINAL_IDLE_TIMEOUT", 0),
	}
}

func (c Config) Enabled() bool {
	return c.Addr != "" && c.User != "" && c.KeyFile != "" && c.KnownHosts != ""
}

type ticket struct {
	userID, workspaceID string
	expires             time.Time
}

// Service issues tickets and serves terminal sessions.
type Service struct {
	cfg        Config
	checkOrign func(*http.Request) bool

	mu      sync.Mutex
	tickets map[string]ticket
	active  map[string]struct{} // "workspace|user" with a live session
	now     func() time.Time
	// shared replaces the maps above when several API instances run: a ticket
	// minted on one is redeemed on another.
	shared redis.UniversalClient
}

const (
	ticketKey  = "zbs:terminal:ticket:"
	sessionKey = "zbs:terminal:session:"
	sessionTTL = time.Minute
)

// Share keeps tickets and the one-session-per-user limit in Redis.
func (s *Service) Share(rdb redis.UniversalClient) { s.shared = rdb }

type sharedTicket struct {
	UserID      string `json:"user_id"`
	WorkspaceID string `json:"workspace_id"`
}

func NewService(cfg Config, checkOrigin func(*http.Request) bool) *Service {
	return &Service{
		cfg: cfg, checkOrign: checkOrigin,
		tickets: map[string]ticket{}, active: map[string]struct{}{},
		now: time.Now,
	}
}

func (s *Service) Enabled() bool { return s != nil && s.cfg.Enabled() }
func (s *Service) Label() string {
	if s.cfg.Label != "" {
		return s.cfg.Label
	}
	return s.cfg.Addr
}

// IssueTicket mints a single-use ticket bound to one user and workspace.
func (s *Service) IssueTicket(userID, workspaceID string) (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	id := base64.RawURLEncoding.EncodeToString(buf)
	if s.shared != nil {
		data, err := json.Marshal(sharedTicket{userID, workspaceID})
		if err != nil {
			return "", err
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		return id, s.shared.Set(ctx, ticketKey+id, data, ticketTTL).Err()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	for k, t := range s.tickets {
		if now.After(t.expires) {
			delete(s.tickets, k)
		}
	}
	s.tickets[id] = ticket{userID: userID, workspaceID: workspaceID, expires: now.Add(ticketTTL)}
	return id, nil
}

func (s *Service) redeem(id, workspaceID string) (ticket, bool) {
	if s.shared != nil {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var t sharedTicket
		data, err := s.shared.GetDel(ctx, ticketKey+id).Bytes() // single use
		if err != nil || json.Unmarshal(data, &t) != nil || t.WorkspaceID != workspaceID {
			return ticket{}, false
		}
		return ticket{userID: t.UserID, workspaceID: t.WorkspaceID}, true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tickets[id]
	delete(s.tickets, id) // single use, even when rejected
	if !ok || s.now().After(t.expires) || t.workspaceID != workspaceID {
		return ticket{}, false
	}
	return t, true
}

// acquire reserves the user's only session; call the result to free it.
func (s *Service) acquire(key string) (func(), bool) {
	if s.shared == nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, busy := s.active[key]; busy {
			return nil, false
		}
		s.active[key] = struct{}{}
		return func() {
			s.mu.Lock()
			delete(s.active, key)
			s.mu.Unlock()
		}, true
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if ok, err := s.shared.SetNX(ctx, sessionKey+key, 1, sessionTTL).Result(); err != nil || !ok {
		return nil, false
	}
	// The key is renewed while the session lives, so a killed instance frees
	// it after sessionTTL.
	done := make(chan struct{})
	go func() {
		tick := time.NewTicker(sessionTTL / 3)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				s.shared.Expire(context.Background(), sessionKey+key, sessionTTL)
			}
		}
	}()
	return func() {
		close(done)
		s.shared.Del(context.Background(), sessionKey+key)
	}, true
}

func (s *Service) sshConfig() (*ssh.ClientConfig, error) {
	keyBytes, err := os.ReadFile(s.cfg.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("read key: %w", err)
	}
	signer, err := ssh.ParsePrivateKey(keyBytes)
	if err != nil {
		return nil, fmt.Errorf("parse key: %w", err)
	}
	hostKey, err := knownhosts.New(s.cfg.KnownHosts)
	if err != nil {
		return nil, fmt.Errorf("known_hosts: %w", err)
	}
	return &ssh.ClientConfig{
		User:            s.cfg.User,
		Auth:            []ssh.AuthMethod{ssh.PublicKeys(signer)},
		HostKeyCallback: hostKey,
		Timeout:         dialTimeout,
	}, nil
}

type controlMsg struct {
	Type string `json:"type"`
	Cols uint32 `json:"cols"`
	Rows uint32 `json:"rows"`
}

// HandleWebSocket redeems ?ticket= for workspace {workspaceID} and runs a shell.
func (s *Service) HandleWebSocket(w http.ResponseWriter, r *http.Request, workspaceID string) {
	if !s.Enabled() {
		http.Error(w, `{"error":"terminal is not configured"}`, http.StatusNotFound)
		return
	}
	t, ok := s.redeem(r.URL.Query().Get("ticket"), workspaceID)
	if !ok {
		http.Error(w, `{"error":"invalid or expired ticket"}`, http.StatusUnauthorized)
		return
	}
	key := workspaceID + "|" + t.userID
	release, free := s.acquire(key)
	if !free {
		http.Error(w, `{"error":"a terminal session is already open"}`, http.StatusConflict)
		return
	}
	defer release()

	up := websocket.Upgrader{CheckOrigin: s.checkOrign}
	conn, err := up.Upgrade(w, r, nil)
	if err != nil {
		slog.Warn("terminal: upgrade failed", "error", err)
		return
	}
	defer conn.Close()
	conn.SetReadLimit(maxInbound)

	start := time.Now()
	slog.Info("terminal: session start", "user_id", t.userID, "workspace_id", workspaceID, "target", s.cfg.Addr)
	err = s.run(r.Context(), conn)
	slog.Info("terminal: session end", "user_id", t.userID, "workspace_id", workspaceID, "target", s.cfg.Addr,
		"duration", time.Since(start).Round(time.Second).String(), "error", errString(err))
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (s *Service) run(parent context.Context, conn *websocket.Conn) error {
	cfg, err := s.sshConfig()
	if err != nil {
		slog.Error("terminal: ssh config", "error", err)
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","message":"terminal misconfigured"}`))
		return err
	}
	netConn, err := net.DialTimeout("tcp", s.cfg.Addr, dialTimeout)
	if err != nil {
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","message":"cannot reach host"}`))
		return err
	}
	sc, chans, reqs, err := ssh.NewClientConn(netConn, s.cfg.Addr, cfg)
	if err != nil {
		netConn.Close()
		_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"error","message":"ssh handshake failed"}`))
		return err
	}
	client := ssh.NewClient(sc, chans, reqs)
	defer client.Close()
	sess, err := client.NewSession()
	if err != nil {
		return err
	}
	defer sess.Close()

	if err := sess.RequestPty("xterm-256color", 24, 80, ssh.TerminalModes{ssh.ECHO: 1}); err != nil {
		return err
	}
	stdin, err := sess.StdinPipe()
	if err != nil {
		return err
	}
	stdout, err := sess.StdoutPipe()
	if err != nil {
		return err
	}
	if s.cfg.Command != "" {
		err = sess.Start(s.cfg.Command)
	} else {
		err = sess.Shell()
	}
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(parent)
	if d := s.cfg.maxSession(); d > 0 {
		ctx, cancel = context.WithTimeout(parent, d)
	}
	defer cancel()
	go func() { <-ctx.Done(); conn.Close(); sess.Close() }()

	var wmu sync.Mutex
	write := func(typ int, b []byte) error {
		wmu.Lock()
		defer wmu.Unlock()
		_ = conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
		return conn.WriteMessage(typ, b)
	}

	done := make(chan error, 2)
	go func() { // remote -> browser
		buf := make([]byte, 8192)
		for {
			n, err := stdout.Read(buf)
			if n > 0 {
				if werr := write(websocket.BinaryMessage, buf[:n]); werr != nil {
					done <- werr
					return
				}
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = nil
				}
				done <- err
				return
			}
		}
	}()
	var lastInput atomic.Int64
	lastInput.Store(time.Now().UnixNano())
	// Keepalive: pings keep reverse proxies from dropping a quiet socket, and a
	// missing pong (dead browser or network) frees the session.
	_ = conn.SetReadDeadline(time.Now().Add(pongWait))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(pongWait))
	})
	go func() {
		tick := time.NewTicker(pingPeriod)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				if err := write(websocket.PingMessage, nil); err != nil {
					return
				}
				if d := s.cfg.idleTimeout(); d > 0 && time.Since(time.Unix(0, lastInput.Load())) > d {
					done <- errors.New("idle timeout")
					return
				}
			}
		}
	}()
	go func() { // browser -> remote
		for {
			typ, data, err := conn.ReadMessage()
			if err != nil {
				done <- err
				return
			}
			_ = conn.SetReadDeadline(time.Now().Add(pongWait))
			if typ == websocket.BinaryMessage {
				lastInput.Store(time.Now().UnixNano())
			}
			if typ == websocket.TextMessage {
				var m controlMsg
				if json.Unmarshal(data, &m) == nil && m.Type == "resize" && m.Cols > 0 && m.Rows > 0 && m.Cols <= 500 && m.Rows <= 200 {
					_ = sess.WindowChange(int(m.Rows), int(m.Cols))
				}
				continue
			}
			if _, err := stdin.Write(data); err != nil {
				done <- err
				return
			}
		}
	}()
	err = <-done
	_ = write(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
	return err
}
