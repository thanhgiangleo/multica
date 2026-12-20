package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
	"github.com/multica-ai/multica/server/pkg/agent"
)

func modelRouteFixture(t *testing.T) (taskID string) {
	t.Helper()
	runtimeID := dbfx.Runtime(t, "model-route runtime")
	agentID := dbfx.Agent(t, "model-route agent", runtimeID)
	issueID := dbfx.Issue(t, "model-route issue")
	return dbfx.Task(t, agentID, testutil.Cols{"issue_id": issueID, "runtime_id": runtimeID, "status": "running"})
}

func reportModelRoute(t *testing.T, taskID string, body any) *testutil.Response {
	t.Helper()
	req := withURLParam(newOwnerDaemonRequest(http.MethodPost, "/api/daemon/tasks/"+taskID+"/model-route", body), "taskId", taskID)
	return testutil.Call(t, testHandler.ReportTaskModelRoute, req)
}

func storedModelRoute(t *testing.T, taskID string) (agent.ModelRoute, bool) {
	t.Helper()
	row, err := testHandler.Queries.GetAgentTask(context.Background(), parseUUID(taskID))
	if err != nil {
		t.Fatal(err)
	}
	if len(row.ZbsModelRoute) == 0 {
		return agent.ModelRoute{}, false
	}
	var got agent.ModelRoute
	if err := json.Unmarshal(row.ZbsModelRoute, &got); err != nil {
		t.Fatalf("stored route is not valid JSON: %v", err)
	}
	return got, true
}

func TestReportTaskModelRoute_StoresLatestObservationOnly(t *testing.T) {
	taskID := modelRouteFixture(t)
	if _, ok := storedModelRoute(t, taskID); ok {
		t.Fatal("a task with no report must have no route")
	}
	first := agent.ModelRoute{Model: "claude-sonnet-5-5", Requested: "alias", Thinking: "high", Source: agent.ModelRouteSourceReported}
	reportModelRoute(t, taskID, first).Want(http.StatusNoContent)
	second := agent.ModelRoute{Model: "qwen-test", Requested: "alias", Thinking: "high", Fallback: true, FallbackSource: "hermes", Source: agent.ModelRouteSourceConfigured}
	reportModelRoute(t, taskID, second).Want(http.StatusNoContent)

	got, ok := storedModelRoute(t, taskID)
	if !ok || got != second {
		t.Fatalf("stored route = %+v (ok=%v), want only the latest %+v", got, ok, second)
	}
	row, err := testHandler.Queries.GetAgentTask(context.Background(), parseUUID(taskID))
	if err != nil {
		t.Fatal(err)
	}
	if resp := taskToResponse(row, testWorkspaceID); string(resp.ModelRoute) != string(row.ZbsModelRoute) {
		t.Fatalf("task response route = %s, want stored %s", resp.ModelRoute, row.ZbsModelRoute)
	}
}

func TestReportTaskModelRoute_RejectsInvalidBodies(t *testing.T) {
	taskID := modelRouteFixture(t)
	good := agent.ModelRoute{Model: "m", Source: agent.ModelRouteSourceReported}
	reportModelRoute(t, taskID, good).Want(http.StatusNoContent)

	for name, body := range map[string]any{
		"empty model":        agent.ModelRoute{Model: "  ", Source: agent.ModelRouteSourceReported},
		"oversized model":    agent.ModelRoute{Model: strings.Repeat("x", 300), Source: agent.ModelRouteSourceReported},
		"unknown source":     agent.ModelRoute{Model: "m", Source: "guess"},
		"unknown fallback":   agent.ModelRoute{Model: "m", Source: agent.ModelRouteSourceReported, FallbackSource: "other"},
		"negative fallbacks": agent.ModelRoute{Model: "m", Source: agent.ModelRouteSourceReported, AttemptedFallbacks: -1},
		"oversized response": agent.ModelRoute{Model: "m", Source: "reported", ResponseModel: strings.Repeat("x", 257)},
		"unknown evidence":   agent.ModelRoute{Model: "m", Source: "reported", Evidence: "guess"},
		"not an object":      "not an object",
	} {
		t.Run(name, func(t *testing.T) {
			reportModelRoute(t, taskID, body).Want(http.StatusBadRequest)
		})
	}
	if got, _ := storedModelRoute(t, taskID); got != good {
		t.Fatalf("a rejected report changed the stored route: %+v", got)
	}
}

func TestReportTaskModelRoute_UnknownTaskAndForeignDaemon(t *testing.T) {
	route := agent.ModelRoute{Model: "m", Source: agent.ModelRouteSourceReported}
	reportModelRoute(t, uuid.NewString(), route).Want(http.StatusNotFound)

	taskID := modelRouteFixture(t)
	req := withURLParam(newDaemonTokenRequest(http.MethodPost, "/api/daemon/tasks/"+taskID+"/model-route", route, uuid.NewString(), "someone-elses-daemon"), "taskId", taskID)
	if resp := testutil.Call(t, testHandler.ReportTaskModelRoute, req); resp.Code == http.StatusNoContent {
		t.Fatal("a daemon from another workspace must not write this task's route")
	}
	if _, ok := storedModelRoute(t, taskID); ok {
		t.Fatal("foreign daemon request stored a route")
	}
}
