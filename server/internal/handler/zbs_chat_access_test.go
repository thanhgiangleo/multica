package handler

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"

	"github.com/multica-ai/multica/server/internal/testutil"
)

// A task token or cloud node PAT acts as the agent owner, so without the
// filter it would inherit the owner's view of chat runs. Machine credentials
// see issue runs only; a human owner sees both.
func TestListAgentTasksHidesChatRunsFromMachineCredentials(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	suffix := uuid.NewString()[:8]
	runtimeID := handlerTestRuntimeID(t)
	agentID := dbfx.Agent(t, "chat-task-filter-"+suffix, runtimeID)
	issueID := dbfx.Issue(t, "Chat task filter "+suffix)
	sessionID := dbfx.ChatSession(t, agentID)
	issueTask := dbfx.Task(t, agentID, testutil.Cols{"issue_id": issueID, "runtime_id": runtimeID})
	chatTask := dbfx.Task(t, agentID, testutil.Cols{"chat_session_id": sessionID, "runtime_id": runtimeID})

	list := func(t *testing.T, actorSource string) map[string]bool {
		t.Helper()
		req := withURLParam(newRequest(http.MethodGet, "/api/agents/"+agentID+"/tasks", nil), "id", agentID)
		if actorSource != "" {
			req.Header.Set("X-Actor-Source", actorSource)
		}
		rec := httptest.NewRecorder()
		testHandler.ListAgentTasks(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("ListAgentTasks(%q): status=%d body=%s", actorSource, rec.Code, rec.Body.String())
		}
		var tasks []struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &tasks); err != nil {
			t.Fatalf("decode tasks: %v (%s)", err, rec.Body.String())
		}
		seen := map[string]bool{}
		for _, task := range tasks {
			seen[task.ID] = true
		}
		return seen
	}

	if seen := list(t, ""); !seen[issueTask] || !seen[chatTask] {
		t.Fatalf("human owner saw %v, want both the issue run %s and the chat run %s", seen, issueTask, chatTask)
	}
	for _, source := range []string{"task_token", "cloud_pat"} {
		if seen := list(t, source); !seen[issueTask] || seen[chatTask] {
			t.Fatalf("%s saw %v, want only the issue run %s", source, seen, issueTask)
		}
	}
}
