package handler

import (
	"context"
	"net/http"
	"testing"

	"github.com/multica-ai/multica/server/internal/testutil"
)

func TestZBSWorkflowModelAtClaim(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	ctx := context.Background()
	runtimeID := dbfx.Runtime(t, "zbs-workflow-runtime")
	agentID := dbfx.Agent(t, "zbs-workflow-agent", runtimeID, testutil.Cols{"model": "test/default"})
	runtime, err := testHandler.Queries.GetAgentRuntime(ctx, parseUUID(runtimeID))
	if err != nil {
		t.Fatal(err)
	}
	save := func(project string, version int, model string) {
		dbfx.Exec(t, `INSERT INTO zbs_workflow_version (workspace_id, project_id, version, steps, actor_id)
			VALUES ($1, $2, $3, jsonb_build_array(jsonb_build_object('name', 'Review', 'agent_id', $4::text, 'model', $5::text, 'thinking_level', '')), $6)`,
			testWorkspaceID, project, version, agentID, model, testUserID)
		dbfx.Cleanup(t, `DELETE FROM zbs_workflow_version WHERE project_id = $1`, project)
	}
	claim := func(taskID string) (string, string) {
		task, err := testHandler.Queries.GetAgentTask(ctx, parseUUID(taskID))
		if err != nil {
			t.Fatal(err)
		}
		resp, _, _, _, _, failure := testHandler.buildClaimedTaskResponse(newOwnerDaemonRequest(http.MethodPost, "/claim", nil), &task, runtime, runtimeID, testWorkspaceID)
		if failure != nil {
			t.Fatalf("claim: %+v", failure)
		}
		return resp.Agent.Model, taskID
	}
	newTask := func(project string) string {
		issue := dbfx.Issue(t, "workflow model "+project, testutil.Cols{"project_id": project})
		id := dbfx.Task(t, agentID, testutil.Cols{"issue_id": issue, "runtime_id": runtimeID, "status": "dispatched"})
		dbfx.Cleanup(t, `DELETE FROM zbs_task_model WHERE task_id = $1`, id)
		return id
	}
	first, second, plain := dbfx.Project(t, "wf one"), dbfx.Project(t, "wf two"), dbfx.Project(t, "wf none")
	off := dbfx.Project(t, "wf off")
	t.Setenv("MULTICA_ZBS_WORKFLOW_PROJECTS", first+","+second+","+plain)
	save(off, 1, "test/model-z")
	if got, _ := claim(newTask(off)); got != "test/default" {
		t.Fatalf("project outside the allowlist = %q", got)
	}
	save(first, 1, "test/model-a")
	save(second, 1, "test/model-b")

	task := newTask(first)
	if got, _ := claim(task); got != "test/model-a" {
		t.Fatalf("first workflow model = %q", got)
	}
	if got, _ := claim(newTask(second)); got != "test/model-b" {
		t.Fatalf("second workflow model = %q", got)
	}
	if got, _ := claim(newTask(plain)); got != "test/default" {
		t.Fatalf("project without workflow = %q", got)
	}
	// An edit reaches new runs only.
	save(first, 2, "test/model-c")
	if got, _ := claim(task); got != "test/model-a" {
		t.Fatalf("claimed run changed model: %q", got)
	}
	if got, _ := claim(newTask(first)); got != "test/model-c" {
		t.Fatalf("new run after edit = %q", got)
	}
	if n := dbfx.Count(t, `SELECT count(*) FROM zbs_task_model WHERE task_id = $1 AND default_model = 'test/default' AND model = 'test/model-a' AND overridden`, task); n != 1 {
		t.Fatalf("audit rows = %d", n)
	}
}
