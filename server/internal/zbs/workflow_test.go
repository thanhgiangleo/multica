package zbs

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/multica-ai/multica/server/internal/testutil"
)

func TestWorkflow(t *testing.T) {
	if testZBSHandler == nil || testPool == nil {
		t.Skip("database unavailable")
	}
	project := dbfx.Project(t, "Workflow project", testutil.Cols{})
	runtime := dbfx.Runtime(t, "workflow-runtime")
	agent := dbfx.Agent(t, "Workflow agent", runtime)
	member := dbfx.User(t, "Workflow member", "workflow-member@example.invalid")
	dbfx.Member(t, testWorkspaceID, member, "member")
	t.Cleanup(func() {
		for _, table := range []string{"zbs_workflow_version", "zbs_task_model"} {
			testPool.Exec(context.Background(), "DELETE FROM "+table+" WHERE project_id = $1", project)
		}
	})
	router := chi.NewRouter()
	router.Route("/api/workspaces/{id}", func(r chi.Router) { Register(r, testZBSHandler, testHandler.Queries) })
	call := func(method, path, user, source, body string, want int) string {
		t.Helper()
		req := httptest.NewRequest(method, "/api/workspaces/"+testWorkspaceID+path, strings.NewReader(body))
		req.Header.Set("X-User-ID", user)
		req.Header.Set("X-Actor-Source", source)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != want {
			t.Fatalf("%s %s: status %d, want %d: %s", method, path, rec.Code, want, rec.Body.String())
		}
		return rec.Body.String()
	}
	url := "/zbs/workflows/" + project
	t.Setenv("MULTICA_ZBS_WORKFLOW_USERS", testUserID)
	// Not allowlisted: the project does not exist for this feature.
	t.Setenv("MULTICA_ZBS_WORKFLOW_PROJECTS", "")
	call(http.MethodGet, url, testUserID, "", "", http.StatusNotFound)
	t.Setenv("MULTICA_ZBS_WORKFLOW_PROJECTS", " "+project+" ,not-a-uuid")
	if got := call(http.MethodGet, "/zbs/workflows", testUserID, "", "", http.StatusOK); !strings.Contains(got, project) {
		t.Fatalf("allowlisted project missing: %s", got)
	}
	// Other accounts and machine credentials see nothing.
	call(http.MethodGet, "/zbs/workflows", member, "", "", http.StatusNotFound)
	call(http.MethodGet, url, member, "", "", http.StatusNotFound)
	call(http.MethodGet, url, testUserID, "task_token", "", http.StatusForbidden)
	body := func(base int, model string) string {
		return `{"base_version":` + string(rune('0'+base)) + `,"steps":[{"name":"Review","agent_id":"` + agent + `","model":"` + model + `","thinking_level":"high"}]}`
	}
	call(http.MethodPut, url, member, "", body(0, "test/model-a"), http.StatusNotFound)
	call(http.MethodPut, url, testUserID, "task_token", body(0, "test/model-a"), http.StatusForbidden)
	call(http.MethodPut, url, testUserID, "", strings.Replace(body(0, "x"), agent, uuid.NewString(), 1), http.StatusBadRequest)
	call(http.MethodPut, url, testUserID, "", body(0, "test/model-a"), http.StatusOK)
	call(http.MethodPut, url, testUserID, "", body(0, "test/model-b"), http.StatusConflict)
	call(http.MethodPut, url, testUserID, "", body(1, "test/model-b"), http.StatusOK)
	// Human and script steps take part without an agent or a model.
	call(http.MethodPut, url, testUserID, "", `{"base_version":2,"steps":[{"kind":"script","name":"Collect","model":"x"}]}`, http.StatusBadRequest)
	call(http.MethodPut, url, testUserID, "", `{"base_version":2,"steps":[{"kind":"script","name":"Collect"},{"kind":"human","name":"Approve","label":"ok","return_label":"redo"},{"kind":"agent","name":"Review","agent_id":"`+agent+`","model":"test/model-b","thinking_level":"high","parallel":true}]}`, http.StatusOK)
	got := call(http.MethodGet, url, testUserID, "", "", http.StatusOK)
	if !strings.Contains(got, `"version":3`) || !strings.Contains(got, "test/model-a") {
		t.Fatalf("history missing: %s", got)
	}
	// A scoped account is limited to its own projects; saving still needs admin.
	other := dbfx.Project(t, "Other workflow project", testutil.Cols{})
	t.Setenv("MULTICA_ZBS_WORKFLOW_PROJECTS", project+","+other)
	t.Setenv("MULTICA_ZBS_WORKFLOW_USERS", testUserID+", "+member+":"+project)
	list := call(http.MethodGet, "/zbs/workflows", member, "", "", http.StatusOK)
	if !strings.Contains(list, project) || strings.Contains(list, other) {
		t.Fatalf("scoped list: %s", list)
	}
	if got := call(http.MethodGet, url, member, "", "", http.StatusOK); !strings.Contains(got, `"can_edit":false`) {
		t.Fatalf("scoped member can edit: %s", got)
	}
	call(http.MethodGet, "/zbs/workflows/"+other, member, "", "", http.StatusNotFound)
	call(http.MethodGet, "/zbs/workflows/"+other, testUserID, "", "", http.StatusOK)
	for _, tc := range []struct {
		project string
		want    int
	}{{project, http.StatusOK}, {other, http.StatusNotFound}} {
		issue := dbfx.Issue(t, "Scoped run "+tc.project, testutil.Cols{"project_id": tc.project})
		call(http.MethodGet, "/zbs/issues/"+issue+"/task-models", member, "", "", tc.want)
	}
	if _, err := testPool.Exec(context.Background(), `UPDATE member SET role = 'admin' WHERE workspace_id = $1 AND user_id = $2`, testWorkspaceID, member); err != nil {
		t.Fatal(err)
	}
	// Keeping each agent's model as it is, so no agent permission is involved.
	call(http.MethodPut, url, member, "", `{"base_version":3,"steps":[{"kind":"agent","name":"Review","agent_id":"`+agent+`","model":"test/model-b","thinking_level":"high"}]}`, http.StatusOK)
	call(http.MethodPut, "/zbs/workflows/"+other, member, "", `{"base_version":0,"steps":[]}`, http.StatusNotFound)
}
