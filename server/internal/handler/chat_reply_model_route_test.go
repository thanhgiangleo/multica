package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

func TestChatRepliesRetainModelEvidence(t *testing.T) {
	if testHandler == nil {
		t.Skip("database unavailable")
	}
	agentID := createHandlerTestAgent(t, "ReplyModelEvidence", []byte("[]"))
	sessionID := createHandlerTestChatSession(t, agentID)
	taskID := insertPendingChatTask(t, agentID, sessionID, "running")
	const route = `{"model":"provider/model-b","requested":"alias","response_model":"provider/model-b","evidence":"response","thinking":"high","fallback":false,"source":"reported"}`
	if _, err := testPool.Exec(context.Background(), `UPDATE agent_task_queue SET status='completed', zbs_model_route=$2::jsonb WHERE id=$1`, taskID, route); err != nil {
		t.Fatal(err)
	}
	if _, err := testPool.Exec(context.Background(), `INSERT INTO chat_message(chat_session_id,role,content,task_id) VALUES($1,'assistant','done',$2),($1,'user','question',$2)`, sessionID, taskID); err != nil {
		t.Fatal(err)
	}
	req := withChatTestWorkspaceCtx(t, withURLParam(newRequestAs(testUserID, http.MethodGet, "/api/chat/sessions/"+sessionID+"/messages", nil), "sessionId", sessionID))
	w := httptest.NewRecorder()
	testHandler.ListChatMessages(w, req)
	if w.Code != 200 {
		t.Fatalf("list: %d %s", w.Code, w.Body.String())
	}
	var messages []map[string]json.RawMessage
	if err := json.Unmarshal(w.Body.Bytes(), &messages); err != nil {
		t.Fatal(err)
	}
	if len(messages) != 2 {
		t.Fatalf("expected both fixture messages, got %d", len(messages))
	}
	for _, m := range messages {
		if string(m["role"]) == `"assistant"` {
			var got map[string]any
			if err := json.Unmarshal(m["model_route"], &got); err != nil {
				t.Fatalf("reply lost model evidence: %s (%v)", w.Body.String(), err)
			}
			if got["response_model"] != "provider/model-b" || got["evidence"] != "response" {
				t.Fatalf("wrong evidence: %v", got)
			}
		} else if _, present := m["model_route"]; present {
			t.Fatal("user message must not carry model route")
		}
	}
	page := fetchChatMessagesPageForTest(t, sessionID, url.Values{"limit": {"10"}})
	raw, _ := json.Marshal(page)
	var parsed struct {
		Messages []map[string]json.RawMessage `json:"messages"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatal(err)
	}
	if len(parsed.Messages) != 2 {
		t.Fatalf("expected both paginated messages, got %d", len(parsed.Messages))
	}
	for _, m := range parsed.Messages {
		if string(m["role"]) == `"assistant"` && len(m["model_route"]) == 0 {
			t.Fatal("paginated reply lost model evidence")
		}
	}
}
