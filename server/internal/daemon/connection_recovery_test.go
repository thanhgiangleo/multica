package daemon

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/multica-ai/multica/server/pkg/protocol"
)

func connectionTestDaemon(baseURL string) *Daemon {
	d := freshDaemon(baseURL)
	d.cfg.Agents = map[string]AgentEntry{}
	d.agentDiscoveryKick = make(chan struct{}, 1)
	return d
}

// A hostname that cannot resolve must stop the diagnosis: later steps would
// describe a network path the runtime never reached.
func TestDiagnoseConnectionReportsDNSFailureAndStops(t *testing.T) {
	d := connectionTestDaemon("http://runtime.invalid")
	steps := d.diagnoseConnection(context.Background(), "hermes")
	if len(steps) != 3 {
		t.Fatalf("want dns, multica, cli; got %+v", steps)
	}
	if steps[0].Name != "dns" || steps[0].Status != "failed" || steps[0].Code != "dns_failed" {
		t.Fatalf("dns step = %+v", steps[0])
	}
	for _, s := range steps[1:] {
		if s.Status != "skipped" {
			t.Fatalf("%s must be skipped after a DNS failure, got %+v", s.Name, s)
		}
	}
}

func TestDiagnoseConnectionPassesForIPHostWithoutDNS(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	d := connectionTestDaemon(srv.URL)
	// The test host is an IP literal, so DNS is skipped by design; the CLI is
	// unknown for a test daemon and must report skipped rather than passed.
	steps := d.diagnoseConnection(context.Background(), "hermes")
	if steps[0].Status != "passed" {
		t.Fatalf("dns on an IP host = %+v", steps[0])
	}
	if steps[1].Name != "multica" || steps[1].Status != "passed" {
		t.Fatalf("multica step = %+v", steps[1])
	}
	if steps[2].Name != "cli" || steps[2].Status != "skipped" || steps[2].Code != "cli_unavailable" {
		t.Fatalf("cli step = %+v", steps[2])
	}
}

func TestDiagnoseConnectionMapsServerError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	d := connectionTestDaemon(srv.URL)
	steps := d.diagnoseConnection(context.Background(), "claude")
	if steps[1].Status != "failed" || steps[1].Code != "server_failed" {
		t.Fatalf("multica step = %+v", steps[1])
	}
	if steps[2].Status != "skipped" {
		t.Fatalf("cli must be skipped when the server is unreachable: %+v", steps[2])
	}
}

// reportCapture records the daemon's report so the test can assert on what
// the server would have received.
type reportCapture struct {
	mu   sync.Mutex
	body protocol.ConnectionResult
}

func connectionFakeServer(t *testing.T, healthStatus int, claim []protocol.ConnectionCommand) (*httptest.Server, *reportCapture) {
	t.Helper()
	cap := &reportCapture{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/health":
			w.WriteHeader(healthStatus)
		case strings.HasSuffix(r.URL.Path, "/connection/claim"):
			_ = json.NewEncoder(w).Encode(claim)
		case strings.Contains(r.URL.Path, "/connection/") && strings.HasSuffix(r.URL.Path, "/result"):
			cap.mu.Lock()
			defer cap.mu.Unlock()
			if err := json.NewDecoder(r.Body).Decode(&cap.body); err != nil {
				t.Errorf("decode report: %v", err)
			}
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, cap
}

func TestCheckReportsCompletedWithoutReconnect(t *testing.T) {
	cmd := protocol.ConnectionCommand{ID: "req-1", RuntimeID: "rt-1", Provider: "codex", Action: "check"}
	srv, cap := connectionFakeServer(t, http.StatusOK, []protocol.ConnectionCommand{cmd})
	d := connectionTestDaemon(srv.URL)
	d.runConnectionCommand(context.Background(), cmd)
	cap.mu.Lock()
	defer cap.mu.Unlock()
	if cap.body.Status != "completed" {
		t.Fatalf("status = %q steps = %+v", cap.body.Status, cap.body.Steps)
	}
	if len(d.agentDiscoveryKick) != 0 {
		t.Fatal("a check must not kick discovery")
	}
}

// Recovery re-registers asynchronously, so it reports "verifying" and leaves
// the outcome to the server's heartbeat check.
func TestRecoverReportsVerifyingAndKicksDiscovery(t *testing.T) {
	cmd := protocol.ConnectionCommand{ID: "req-2", RuntimeID: "rt-1", Provider: "hermes", Action: "recover"}
	srv, cap := connectionFakeServer(t, http.StatusOK, []protocol.ConnectionCommand{cmd})
	d := connectionTestDaemon(srv.URL)
	d.agentVersions["hermes"] = "0.1.0"
	d.runConnectionCommand(context.Background(), cmd)
	cap.mu.Lock()
	defer cap.mu.Unlock()
	if cap.body.Status != "verifying" {
		t.Fatalf("status = %q steps = %+v", cap.body.Status, cap.body.Steps)
	}
	select {
	case <-d.agentDiscoveryKick:
	default:
		t.Fatal("recovery must kick agent discovery to re-probe the CLI")
	}
	d.mu.Lock()
	_, cached := d.agentVersions["hermes"]
	d.mu.Unlock()
	if cached {
		t.Fatal("recovery must drop the cached CLI verdict")
	}
}

// Recover must not kick discovery when the diagnosis already failed. When the
// daemon's own DNS is broken the report cannot reach the server either, so
// assert on the local side effect only.
func TestRecoverFailsWithoutReconnectWhenDNSFails(t *testing.T) {
	cmd := protocol.ConnectionCommand{ID: "req-3", RuntimeID: "rt-1", Provider: "hermes", Action: "recover"}
	d := connectionTestDaemon("http://runtime.invalid")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	d.runConnectionCommand(ctx, cmd)
	if len(d.agentDiscoveryKick) != 0 {
		t.Fatal("a failed diagnosis must not kick discovery")
	}
}
