package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"context"
)

func pendingTaskBody(t *testing.T, sessionID string) map[string]json.RawMessage {
	t.Helper()
	req := withURLParam(
		newRequestAs(testUserID, http.MethodGet, "/api/chat/sessions/"+sessionID+"/pending-task", nil),
		"sessionId", sessionID,
	)
	w := httptest.NewRecorder()
	testHandler.GetPendingChatTask(w, chatPendingCtxAs(t, req, testUserID))
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode pending task: %v", err)
	}
	return body
}

// The chat status line is fed by the pending-task endpoint, not by the task
// list, so the route has to travel on it.
func TestGetPendingChatTask_CarriesTheReportedModelRoute(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	agentID := createHandlerTestAgent(t, "PendingModelRouteAgent", []byte("[]"))
	sessionID := createHandlerTestChatSession(t, agentID)
	taskID := insertPendingChatTask(t, agentID, sessionID, "running")

	if _, present := pendingTaskBody(t, sessionID)["model_route"]; present {
		t.Fatal("a task that reported nothing must not carry a model_route")
	}

	const route = `{"model":"openai/cc/claude-sonnet-5-5","requested":"alias","thinking":"high","fallback":false,"source":"reported"}`
	if _, err := testPool.Exec(context.Background(), `UPDATE agent_task_queue SET zbs_model_route = $2::jsonb WHERE id = $1`, taskID, route); err != nil {
		t.Fatalf("store route: %v", err)
	}
	got, present := pendingTaskBody(t, sessionID)["model_route"]
	if !present {
		t.Fatal("pending-task dropped the stored model_route")
	}
	var parsed struct {
		Model, Thinking, Source string
		Fallback                bool
	}
	if err := json.Unmarshal(got, &parsed); err != nil {
		t.Fatalf("decode route: %v", err)
	}
	if parsed.Model != "openai/cc/claude-sonnet-5-5" || parsed.Thinking != "high" || parsed.Source != "reported" || parsed.Fallback {
		t.Fatalf("route did not round-trip: %s", got)
	}
}
