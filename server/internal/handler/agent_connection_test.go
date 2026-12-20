package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/multica-ai/multica/server/internal/testutil"
)

func newConnectionFixture(t *testing.T, status string, extra testutil.Cols) (agentID, runtimeID string) {
	t.Helper()
	cols := testutil.Cols{"runtime_mode": "local", "provider": "hermes", "status": status}
	for k, v := range extra {
		cols[k] = v
	}
	runtimeID = dbfx.Runtime(t, "connection runtime "+status, cols)
	agentID = dbfx.Agent(t, "connection agent "+status, runtimeID)
	t.Cleanup(func() {
		testPool.Exec(context.Background(), `DELETE FROM zbs_agent_connection_request WHERE agent_id = $1`, agentID)
	})
	return agentID, runtimeID
}

func requestAgentConnection(t *testing.T, agentID, action string) *httptest.ResponseRecorder {
	t.Helper()
	req := newRequestAs(testUserID, http.MethodPost, "/api/agents/"+agentID+"/connection", map[string]string{"action": action})
	req = withURLParam(req, "id", agentID)
	req = withChatTestWorkspaceCtx(t, req)
	w := httptest.NewRecorder()
	testHandler.RequestAgentConnection(w, req)
	return w
}

func getAgentConnection(t *testing.T, agentID string) *httptest.ResponseRecorder {
	t.Helper()
	req := newRequestAs(testUserID, http.MethodGet, "/api/agents/"+agentID+"/connection", nil)
	req = withURLParam(req, "id", agentID)
	req = withChatTestWorkspaceCtx(t, req)
	w := httptest.NewRecorder()
	testHandler.GetAgentConnection(w, req)
	return w
}

// Recovery is refused while the runtime is healthy: the button is disabled in
// the UI, and the server enforces the same rule for anything else calling it.
func TestAgentConnectionRecoveryRejectsOnline(t *testing.T) {
	if testHandler == nil {
		t.Skip("database unavailable")
	}
	agentID, _ := newConnectionFixture(t, "online", nil)
	w := requestAgentConnection(t, agentID, "recover")
	if w.Code != http.StatusConflict {
		t.Fatalf("online recovery: %d %s", w.Code, w.Body.String())
	}
	if n := dbfx.Count(t, `SELECT count(*) FROM zbs_agent_connection_request WHERE agent_id = $1`, agentID); n != 0 {
		t.Fatalf("online recovery enqueued %d request(s)", n)
	}
}

// A check is allowed while online: it is read-only diagnosis.
func TestAgentConnectionCheckAllowedWhileOnline(t *testing.T) {
	if testHandler == nil {
		t.Skip("database unavailable")
	}
	agentID, _ := newConnectionFixture(t, "online", nil)
	w := requestAgentConnection(t, agentID, "check")
	if w.Code != http.StatusOK {
		t.Fatalf("online check: %d %s", w.Code, w.Body.String())
	}
	var got struct {
		Status string `json:"status"`
		Action string `json:"action"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Action != "check" || got.Status != "pending" {
		t.Fatalf("response = %+v", got)
	}
}

// Unsupported providers are refused rather than queued for a daemon that will
// never claim them.
func TestAgentConnectionRejectsNonBuiltinRuntime(t *testing.T) {
	if testHandler == nil {
		t.Skip("database unavailable")
	}
	agentID, _ := newConnectionFixture(t, "offline", testutil.Cols{"provider": "handler_test_runtime"})
	w := requestAgentConnection(t, agentID, "recover")
	if w.Code != http.StatusBadRequest {
		t.Fatalf("non-builtin runtime: %d %s", w.Code, w.Body.String())
	}
}

// The full path: recover while offline, daemon claims, daemon reports, and the
// server only marks it completed once a heartbeat newer than the request
// proves the runtime is back.
func TestAgentConnectionRecoveryCompletesOnFreshHeartbeat(t *testing.T) {
	if testHandler == nil {
		t.Skip("database unavailable")
	}
	agentID, runtimeID := newConnectionFixture(t, "offline", nil)
	w := requestAgentConnection(t, agentID, "recover")
	if w.Code != http.StatusOK {
		t.Fatalf("offline recovery: %d %s", w.Code, w.Body.String())
	}
	var queued struct {
		ID     string `json:"id"`
		Status string `json:"status"`
		Action string `json:"action"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &queued); err != nil {
		t.Fatal(err)
	}
	if queued.ID == "" || queued.Status != "pending" || queued.Action != "recover" {
		t.Fatalf("queued = %+v", queued)
	}

	claim := newOwnerDaemonRequest(http.MethodPost, "/api/daemon/runtimes/"+runtimeID+"/connection/claim", nil)
	claim = withURLParam(claim, "runtimeId", runtimeID)
	cw := httptest.NewRecorder()
	testHandler.ClaimAgentConnection(cw, claim)
	if cw.Code != http.StatusOK {
		t.Fatalf("claim: %d %s", cw.Code, cw.Body.String())
	}
	var commands []struct {
		ID     string `json:"id"`
		Action string `json:"action"`
	}
	if err := json.Unmarshal(cw.Body.Bytes(), &commands); err != nil {
		t.Fatal(err)
	}
	if len(commands) != 1 || commands[0].ID != queued.ID || commands[0].Action != "recover" {
		t.Fatalf("commands = %+v", commands)
	}

	report := newOwnerDaemonRequest(http.MethodPost, "/api/daemon/runtimes/"+runtimeID+"/connection/"+queued.ID+"/result", map[string]any{
		"status": "verifying",
		"steps": []map[string]string{
			{"name": "dns", "status": "passed"},
			{"name": "multica", "status": "passed"},
			{"name": "cli", "status": "passed"},
		},
	})
	report = withURLParams(report, "runtimeId", runtimeID, "requestId", queued.ID)
	rw := httptest.NewRecorder()
	testHandler.ReportAgentConnection(rw, report)
	if rw.Code != http.StatusOK {
		t.Fatalf("report: %d %s", rw.Code, rw.Body.String())
	}

	// Still "verifying": registration alone is not proof.
	if got := getAgentConnection(t, agentID); !containsJSONField(got.Body.Bytes(), "status", "verifying") {
		t.Fatalf("before heartbeat: %s", got.Body.String())
	}

	// A heartbeat newer than the request settles it as completed.
	dbfx.Exec(t, `UPDATE agent_runtime SET status = 'online', last_seen_at = now() + interval '1 second' WHERE id = $1`, runtimeID)
	if got := getAgentConnection(t, agentID); !containsJSONField(got.Body.Bytes(), "status", "completed") {
		t.Fatalf("after heartbeat: %s", got.Body.String())
	}
}

func containsJSONField(body []byte, key, want string) bool {
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		return false
	}
	v, _ := got[key].(string)
	return v == want
}

// A request nobody answers must not leave the UI spinning forever.
func TestAgentConnectionExpiresWhenDaemonNeverReports(t *testing.T) {
	if testHandler == nil {
		t.Skip("database unavailable")
	}
	agentID, _ := newConnectionFixture(t, "offline", nil)
	if w := requestAgentConnection(t, agentID, "recover"); w.Code != http.StatusOK {
		t.Fatalf("offline recovery: %d %s", w.Code, w.Body.String())
	}
	dbfx.Exec(t, `UPDATE zbs_agent_connection_request SET expires_at = now() - interval '1 second' WHERE agent_id = $1`, agentID)
	got := getAgentConnection(t, agentID)
	if !containsJSONField(got.Body.Bytes(), "code", "daemon_unreachable") {
		t.Fatalf("expired request: %s", got.Body.String())
	}
}
