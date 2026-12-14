package handler

// DeleteChatTurn removes one finished turn — its user input, its reply (or
// failure), and its execution transcript — and retires the provider session
// that turn drove, so the next turn resumes the last healthy session instead
// of replaying the poisoned transcript. The claim path's fallback
// (GetLastChatTaskSession) already skips retired sessions, so retiring is the
// one step that makes "delete this turn" true for future model context rather
// than only for the rendered transcript.

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/multica-ai/multica/server/internal/testutil"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// seedTurnSession builds a chat session whose resume pointer names the
// poisoned turn's session, with one earlier healthy turn behind it so the
// claim fallback has a session to land on after the poisoned one is retired.
func seedTurnSession(t *testing.T, agentID, runtimeID, sessionID string) (taskID, badSessionID string) {
	t.Helper()
	ctx := context.Background()
	dbfx.Exec(t, `
		UPDATE chat_session SET session_id = $1, runtime_id = $2, work_dir = '/turn-delete'
		WHERE id = $3
	`, "later-sess", runtimeID, sessionID)
	dbfx.Exec(t, `
		INSERT INTO agent_task_queue (
			agent_id, runtime_id, chat_session_id, status, priority,
			started_at, completed_at, session_id, work_dir
		)
		VALUES ($1, $2, $3, 'completed', 0, now() - interval '2 hours', now() - interval '2 hours', 'prev-sess', '/turn-delete')
	`, agentID, runtimeID, sessionID)
	dbfx.Exec(t, `
		INSERT INTO agent_task_queue (
			agent_id, runtime_id, chat_session_id, status, priority,
			started_at, completed_at, session_id, work_dir, failure_reason
		)
		VALUES ($1, $2, $3, 'failed', 0, now() - interval '1 hour', now() - interval '1 hour', 'bad-sess', '/turn-delete', 'agent_error')
	`, agentID, runtimeID, sessionID)
	// A healthy turn that ran AFTER the poisoned one: it resumed bad-sess, so
	// its provider context carries the poisoned lines and must be retired too.
	dbfx.Exec(t, `
		INSERT INTO agent_task_queue (
			agent_id, runtime_id, chat_session_id, status, priority,
			started_at, completed_at, session_id, work_dir
		)
		VALUES ($1, $2, $3, 'completed', 0, now(), now(), 'later-sess', '/turn-delete')
	`, agentID, runtimeID, sessionID)
	if err := testPool.QueryRow(ctx, `
		SELECT id FROM agent_task_queue
		WHERE chat_session_id = $1 AND session_id = 'bad-sess'
	`, sessionID).Scan(&taskID); err != nil {
		t.Fatalf("load poisoned task: %v", err)
	}
	badSessionID = "bad-sess"
	dbfx.Insert(t, "chat_message", testutil.Cols{
		"chat_session_id": sessionID, "role": "user", "content": "do the thing", "task_id": taskID,
	})
	dbfx.Insert(t, "chat_message", testutil.Cols{
		"chat_session_id": sessionID, "role": "assistant", "content": "provider error",
		"task_id": taskID, "failure_reason": "agent_error",
	})
	dbfx.Insert(t, "task_message", testutil.Cols{
		"task_id": taskID, "seq": 1, "type": "error", "content": "unexpected tool_use_id",
	})
	dbfx.Exec(t, `
		INSERT INTO chat_wakeup (
			id, workspace_id, chat_session_id, agent_id, requester_id, source_task_id,
			title, instruction, kind, condition_state, next_eval_at, fire_at,
			expires_at, status, check_count
		)
		VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, 'w', 'check later', 'at', 'pending', now(), now(), now(), 'active', 0)
	`, testWorkspaceID, sessionID, agentID, testUserID, taskID)
	return taskID, badSessionID
}

func deleteTurn(t *testing.T, sessionID, messageID string) *httptest.ResponseRecorder {
	t.Helper()
	return deleteTurnAs(t, sessionID, messageID, "")
}

// deleteTurnAs lets a case declare which actor source the request carries, so
// the machine-credential backstop is exercised through the real handler.
func deleteTurnAs(t *testing.T, sessionID, messageID, actorSource string) *httptest.ResponseRecorder {
	t.Helper()
	req := newRequest(http.MethodDelete, "/api/chat/sessions/"+sessionID+"/messages/"+messageID+"/turn", nil)
	if actorSource != "" {
		req.Header.Set("X-Actor-Source", actorSource)
	}
	// withURLParam builds a fresh route context per call, so both params are
	// stamped at once.
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("sessionId", sessionID)
	rctx.URLParams.Add("messageId", messageID)
	req = req.WithContext(context.WithValue(req.Context(), chi.RouteCtxKey, rctx))
	req = withChatTestWorkspaceCtx(t, req)
	w := httptest.NewRecorder()
	testHandler.DeleteChatTurn(w, req)
	return w
}

func TestDeleteChatTurn_RemovesTurnAndRetiresSession(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	ctx := context.Background()
	agentID := createHandlerTestAgent(t, "TurnDeleteAgent", []byte("[]"))
	runtimeID := handlerTestRuntimeID(t)
	sessionID := createHandlerTestChatSession(t, agentID)

	taskID, badSessionID := seedTurnSession(t, agentID, runtimeID, sessionID)
	var assistantID string
	if err := testPool.QueryRow(ctx, `
		SELECT id FROM chat_message WHERE task_id = $1 AND role = 'assistant'
	`, taskID).Scan(&assistantID); err != nil {
		t.Fatalf("load assistant message: %v", err)
	}

	w := deleteTurn(t, sessionID, assistantID)
	if w.Code != http.StatusOK {
		t.Fatalf("DeleteChatTurn: expected 200, got %d: %s", w.Code, w.Body.String())
	}

	var messageRows, transcriptRows, wakeupRows int
	testPool.QueryRow(ctx, `SELECT count(*) FROM chat_message WHERE task_id = $1`, taskID).Scan(&messageRows)
	testPool.QueryRow(ctx, `SELECT count(*) FROM task_message WHERE task_id = $1`, taskID).Scan(&transcriptRows)
	testPool.QueryRow(ctx, `SELECT count(*) FROM chat_wakeup WHERE chat_session_id = $1`, sessionID).Scan(&wakeupRows)
	if messageRows != 0 {
		t.Fatalf("turn messages not deleted: %d rows left", messageRows)
	}
	if transcriptRows != 0 {
		t.Fatalf("turn transcript not deleted: %d rows left", transcriptRows)
	}
	if wakeupRows != 0 {
		t.Fatalf("wakeup rows not pruned: %d rows left", wakeupRows)
	}

	// The provider session the turn drove must be retired, so the claim
	// fallback refuses to resume it.
	var retired *string
	testPool.QueryRow(ctx, `SELECT retired_session_id FROM agent_task_queue WHERE id = $1`, taskID).Scan(&retired)
	if retired == nil || *retired != badSessionID {
		t.Fatalf("poisoned session not retired: retired_session_id=%v, want %q", retired, badSessionID)
	}
	// The later healthy turn resumed bad-sess, so its context carries the
	// poisoned lines and its session is retired as well — not just the
	// deleted turn's own row.
	var laterRetired *string
	testPool.QueryRow(ctx, `
		SELECT retired_session_id FROM agent_task_queue
		WHERE chat_session_id = $1 AND session_id = 'later-sess'
	`, sessionID).Scan(&laterRetired)
	if laterRetired == nil || *laterRetired != "later-sess" {
		t.Fatalf("later resumed session not retired: %v", laterRetired)
	}

	// And the session pointer must no longer name it, whatever it points at now.
	var pointer string
	if err := testPool.QueryRow(ctx, `SELECT COALESCE(session_id, '') FROM chat_session WHERE id = $1`, sessionID).Scan(&pointer); err != nil {
		t.Fatalf("load session pointer: %v", err)
	}
	if pointer == badSessionID || pointer == "later-sess" {
		t.Fatalf("session pointer still names a poisoned session: %q", pointer)
	}

	// The fallback must land on the healthy earlier session.
	prior, err := testHandler.Queries.GetLastChatTaskSession(ctx, db.GetLastChatTaskSessionParams{
		ChatSessionID: parseUUID(sessionID),
	})
	if err != nil {
		t.Fatalf("GetLastChatTaskSession: %v", err)
	}
	if prior.SessionID.String != "prev-sess" {
		t.Fatalf("fallback session = %q, want prev-sess (retired session must be skipped)", prior.SessionID.String)
	}

	// Deleting again is a clean 404: the turn's messages are gone.
	w2 := deleteTurn(t, sessionID, assistantID)
	if w2.Code != http.StatusNotFound {
		t.Fatalf("repeat delete: expected 404, got %d: %s", w2.Code, w2.Body.String())
	}
}

func TestDeleteChatTurn_RefusesActiveTask(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	ctx := context.Background()
	agentID := createHandlerTestAgent(t, "TurnDeleteActiveAgent", []byte("[]"))
	runtimeID := handlerTestRuntimeID(t)
	sessionID := createHandlerTestChatSession(t, agentID)

	var taskID, messageID string
	dbfx.Exec(t, `
		INSERT INTO agent_task_queue (agent_id, runtime_id, chat_session_id, status, priority)
		VALUES ($1, $2, $3, 'queued', 0)
	`, agentID, runtimeID, sessionID)
	testPool.QueryRow(ctx, `SELECT id FROM agent_task_queue WHERE chat_session_id = $1`, sessionID).Scan(&taskID)
	dbfx.Insert(t, "chat_message", testutil.Cols{
		"chat_session_id": sessionID, "role": "user", "content": "in flight", "task_id": taskID,
	})
	testPool.QueryRow(ctx, `SELECT id FROM chat_message WHERE task_id = $1`, taskID).Scan(&messageID)

	w := deleteTurn(t, sessionID, messageID)
	if w.Code != http.StatusConflict {
		t.Fatalf("DeleteChatTurn on a queued turn: expected 409, got %d: %s", w.Code, w.Body.String())
	}
	var rows int
	testPool.QueryRow(ctx, `SELECT count(*) FROM chat_message WHERE task_id = $1`, taskID).Scan(&rows)
	if rows != 1 {
		t.Fatalf("active turn's message was deleted: %d rows left", rows)
	}
}

func TestDeleteChatTurn_RefusesMessageWithoutTurn(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	ctx := context.Background()
	agentID := createHandlerTestAgent(t, "TurnDeleteNoTaskAgent", []byte("[]"))
	sessionID := createHandlerTestChatSession(t, agentID)

	// An assistant row with no task is not a turn: nothing executed for it,
	// so there is no provider session to retire and nothing to delete.
	messageID := dbfx.Insert(t, "chat_message", testutil.Cols{
		"chat_session_id": sessionID, "role": "assistant", "content": "plain",
	})
	_ = ctx

	w := deleteTurn(t, sessionID, messageID)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("DeleteChatTurn without a task: expected 400, got %d: %s", w.Code, w.Body.String())
	}
}

func TestDeleteChatTurn_KeepsLaterFreshSession(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	ctx := context.Background()
	agentID := createHandlerTestAgent(t, "TurnDeleteFreshAgent", []byte("[]"))
	runtimeID := handlerTestRuntimeID(t)
	sessionID := createHandlerTestChatSession(t, agentID)

	taskID, _ := seedTurnSession(t, agentID, runtimeID, sessionID)
	// A turn after the poisoned one that explicitly started a fresh provider
	// session: its transcript cannot contain the deleted lines, so retiring it
	// would throw away healthy context for nothing.
	dbfx.Exec(t, `
		INSERT INTO agent_task_queue (
			agent_id, runtime_id, chat_session_id, status, priority,
			started_at, completed_at, session_id, work_dir, force_fresh_session
		)
		VALUES ($1, $2, $3, 'completed', 0, now(), now(), 'fresh-sess', '/turn-delete', true)
	`, agentID, runtimeID, sessionID)

	var assistantID string
	if err := testPool.QueryRow(ctx, `
		SELECT id FROM chat_message WHERE task_id = $1 AND role = 'assistant'
	`, taskID).Scan(&assistantID); err != nil {
		t.Fatalf("load assistant message: %v", err)
	}
	if w := deleteTurn(t, sessionID, assistantID); w.Code != http.StatusOK {
		t.Fatalf("DeleteChatTurn: expected 200, got %d: %s", w.Code, w.Body.String())
	}

	var freshRetired *string
	testPool.QueryRow(ctx, `
		SELECT retired_session_id FROM agent_task_queue
		WHERE chat_session_id = $1 AND session_id = 'fresh-sess'
	`, sessionID).Scan(&freshRetired)
	if freshRetired != nil {
		t.Fatalf("fresh session was retired: %q", *freshRetired)
	}
}

func TestDeleteChatTurn_RefusesMachineCredentials(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	agentID := createHandlerTestAgent(t, "TurnDeleteMachineAgent", []byte("[]"))
	runtimeID := handlerTestRuntimeID(t)
	sessionID := createHandlerTestChatSession(t, agentID)
	taskID, _ := seedTurnSession(t, agentID, runtimeID, sessionID)

	var assistantID string
	if err := testPool.QueryRow(context.Background(), `
		SELECT id FROM chat_message WHERE task_id = $1 AND role = 'assistant'
	`, taskID).Scan(&assistantID); err != nil {
		t.Fatalf("load assistant message: %v", err)
	}

	// A task token acts as the runtime owner, so the session gate alone would
	// let an in-flight agent turn delete another turn. Both machine credential
	// kinds must be refused before any row is touched.
	for _, source := range []string{"task_token", "cloud_pat"} {
		w := deleteTurnAs(t, sessionID, assistantID, source)
		if w.Code != http.StatusForbidden {
			t.Fatalf("actor source %q: expected 403, got %d: %s", source, w.Code, w.Body.String())
		}
	}
	var remaining int
	if err := testPool.QueryRow(context.Background(), `
		SELECT count(*) FROM chat_message WHERE task_id = $1
	`, taskID).Scan(&remaining); err != nil {
		t.Fatalf("count messages: %v", err)
	}
	if remaining == 0 {
		t.Fatal("refused request still deleted the turn")
	}
}
