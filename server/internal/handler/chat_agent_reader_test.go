package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// asTaskTokenAgent stamps the headers the auth middleware writes for a `mat_`
// task token. Task tokens are issued to the runtime owner (testUserID here).
func asTaskTokenAgent(req *http.Request, agentID, taskID string) *http.Request {
	req.Header.Set("X-User-ID", testUserID)
	req.Header.Set("X-Actor-Source", "task_token")
	req.Header.Set("X-Agent-ID", agentID)
	req.Header.Set("X-Task-ID", taskID)
	return req
}

func getChatSessionAs(t *testing.T, sessionID string, agentID, taskID string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/chat/sessions/"+sessionID, nil)
	req.Header.Set("X-User-ID", testUserID)
	if agentID != "" {
		req = asTaskTokenAgent(req, agentID, taskID)
	}
	req = withURLParam(req, "sessionId", sessionID)
	req = withChatTestWorkspaceCtx(t, req)
	w := httptest.NewRecorder()
	testHandler.GetChatSession(w, req)
	return w
}

// A guest-triggered run authenticates as the agent owner. It must not inherit
// the owner's read-only view of other owner-visible sessions: only the session
// of its own task is reachable, and never a guest-history transcript.
func TestChatReadGates_TaskTokenAgentPinnedToOwnSession(t *testing.T) {
	if testPool == nil {
		t.Skip("test database not available")
	}
	agentID := createHandlerTestAgent(t, "ChatReaderPinnedAgent", []byte("[]"))
	ownSession := createHandlerTestChatSession(t, agentID)
	ownTask := seedRunningChatTask(t, agentID, ownSession)
	// Upstream also requires the run to be one the runtime owner started; ZBS
	// then pins it to its own session. Both gates must pass for the list.
	dbfx.Exec(t, `UPDATE agent_task_queue SET originator_user_id = $2, accountable_user_id = $2 WHERE id = $1`, ownTask, testUserID)
	otherSession := createHandlerTestChatSession(t, agentID)
	guestSession := createHandlerTestChatSession(t, agentID)
	dbfx.Exec(t, `UPDATE chat_session SET zbs_source_channel_type = 'telegram' WHERE id = $1`, otherSession)
	dbfx.Exec(t, `UPDATE chat_session SET zbs_source_channel_type = 'telegram', zbs_has_guest_history = true WHERE id = $1`, guestSession)

	t.Run("human owner still reads every owner-visible session", func(t *testing.T) {
		for _, id := range []string{ownSession, otherSession, guestSession} {
			if w := getChatSessionAs(t, id, "", ""); w.Code != http.StatusOK {
				t.Fatalf("human GET %s: expected 200, got %d: %s", id, w.Code, w.Body.String())
			}
		}
	})
	t.Run("agent reads its own session", func(t *testing.T) {
		if w := getChatSessionAs(t, ownSession, agentID, ownTask); w.Code != http.StatusOK {
			t.Fatalf("own session: expected 200, got %d: %s", w.Code, w.Body.String())
		}
	})
	t.Run("agent denied other owner-visible session", func(t *testing.T) {
		if w := getChatSessionAs(t, otherSession, agentID, ownTask); w.Code != http.StatusForbidden {
			t.Fatalf("other session: expected 403, got %d: %s", w.Code, w.Body.String())
		}
	})
	t.Run("agent denied guest-history session", func(t *testing.T) {
		if w := getChatSessionAs(t, guestSession, agentID, ownTask); w.Code != http.StatusForbidden {
			t.Fatalf("guest session: expected 403, got %d: %s", w.Code, w.Body.String())
		}
	})
	t.Run("agent list contains only its own session", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/chat/sessions?status=all", nil)
		req = asTaskTokenAgent(req, agentID, ownTask)
		req = withChatTestWorkspaceCtx(t, req)
		w := httptest.NewRecorder()
		testHandler.ListChatSessions(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("list: expected 200, got %d: %s", w.Code, w.Body.String())
		}
		var rows []ChatSessionResponse
		if err := json.Unmarshal(w.Body.Bytes(), &rows); err != nil {
			t.Fatalf("decode list: %v", err)
		}
		for _, row := range rows {
			if row.ID != ownSession {
				t.Fatalf("agent list leaked session %s", row.ID)
			}
		}
	})
	t.Run("agent denied another session's task messages", func(t *testing.T) {
		otherTask := seedRunningChatTask(t, agentID, guestSession)
		req := httptest.NewRequest(http.MethodGet, "/api/tasks/"+otherTask+"/messages", nil)
		req = asTaskTokenAgent(req, agentID, ownTask)
		req = withChatTestWorkspaceCtx(t, withURLParam(req, "taskId", otherTask))
		w := httptest.NewRecorder()
		testHandler.ListTaskMessagesByUser(w, req)
		if w.Code != http.StatusForbidden {
			t.Fatalf("other task messages: expected 403, got %d: %s", w.Code, w.Body.String())
		}
	})
	t.Run("agent attachment reads pinned to own session", func(t *testing.T) {
		otherTask := seedRunningChatTask(t, agentID, otherSession)
		ownAtt := seedAgentChatAttachment(t, agentID, ownSession, ownTask)
		otherAtt := seedAgentChatAttachment(t, agentID, otherSession, otherTask)
		load := func(id string) db.Attachment {
			att, err := testHandler.Queries.GetAttachment(t.Context(), db.GetAttachmentParams{
				ID: util.MustParseUUID(id), WorkspaceID: util.MustParseUUID(testWorkspaceID),
			})
			if err != nil {
				t.Fatalf("load attachment: %v", err)
			}
			return att
		}
		req := asTaskTokenAgent(httptest.NewRequest(http.MethodGet, "/api/attachments/x", nil), agentID, ownTask)
		if !testHandler.canReadChatAttachment(req, testUserID, load(ownAtt)) {
			t.Fatal("agent could not read its own session's attachment")
		}
		if testHandler.canReadChatAttachment(req, testUserID, load(otherAtt)) {
			t.Fatal("agent read another owner-visible session's attachment")
		}
		human := httptest.NewRequest(http.MethodGet, "/api/attachments/x", nil)
		human.Header.Set("X-User-ID", testUserID)
		if !testHandler.canReadChatAttachment(human, testUserID, load(otherAtt)) {
			t.Fatal("human owner lost read access to an owner-visible attachment")
		}
	})
}
