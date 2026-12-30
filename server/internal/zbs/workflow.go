package zbs

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/middleware"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

const (
	maxWorkflowSteps    = 30
	maxWorkflowVersions = 100
)

var workflowThinkingLevels = []string{"", "low", "medium", "high"}

type workflowVersion struct {
	Version   int                       `json:"version"`
	Steps     []handler.ZBSWorkflowStep `json:"steps"`
	ActorID   string                    `json:"actor_id"`
	CreatedAt time.Time                 `json:"created_at"`
}

type workflowTaskModel struct {
	TaskID          string    `json:"task_id"`
	WorkflowVersion int       `json:"workflow_version"`
	StepName        string    `json:"step_name"`
	DefaultModel    string    `json:"default_model"`
	Model           string    `json:"model"`
	ThinkingLevel   string    `json:"thinking_level"`
	Overridden      bool      `json:"overridden"`
	ClaimedAt       time.Time `json:"claimed_at"`
}

// workflowAccess reads MULTICA_ZBS_WORKFLOW_USERS. An entry "<user>" sees every
// workflow project; "<user>:<project>|<project>" only reads the listed ones.
// Unset means nobody.
func workflowAccess(user string) (projects []string, all bool) {
	for _, entry := range strings.Split(os.Getenv("MULTICA_ZBS_WORKFLOW_USERS"), ",") {
		id, scope, scoped := strings.Cut(strings.TrimSpace(entry), ":")
		if !strings.EqualFold(strings.TrimSpace(id), user) {
			continue
		}
		if !scoped {
			return nil, true
		}
		for _, project := range strings.Split(scope, "|") {
			if project = strings.ToLower(strings.TrimSpace(project)); project != "" {
				projects = append(projects, project)
			}
		}
	}
	return projects, false
}

func canViewWorkflow(user, project string) bool {
	projects, all := workflowAccess(user)
	return all || slices.Contains(projects, project)
}

// requireWorkflowViewer hides the workflow pages from accounts with no access.
func requireWorkflowViewer(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := handler.RequireUserID(w, r)
		if !ok {
			return
		}
		if projects, all := workflowAccess(user); all || len(projects) > 0 {
			next.ServeHTTP(w, r)
			return
		}
		handler.WriteError(w, http.StatusNotFound, "not found")
	})
}

// workflowProject resolves a project the caller can see in this workspace.
func (h *Handler) workflowProject(w http.ResponseWriter, r *http.Request) (pgtype.UUID, pgtype.UUID, bool) {
	workspace, err1 := uuid.Parse(chi.URLParam(r, "id"))
	project, err2 := uuid.Parse(chi.URLParam(r, "projectId"))
	ws := pgtype.UUID{Bytes: workspace, Valid: true}
	id := pgtype.UUID{Bytes: project, Valid: true}
	if err1 != nil || err2 != nil || !slices.Contains(handler.ZBSWorkflowProjects(), project.String()) ||
		!canViewWorkflow(r.Header.Get("X-User-ID"), project.String()) {
		handler.WriteError(w, http.StatusNotFound, "project not found")
		return ws, id, false
	}
	if _, err := h.Queries.GetProjectInWorkspace(r.Context(), db.GetProjectInWorkspaceParams{ID: id, WorkspaceID: ws}); err != nil {
		handler.WriteError(w, http.StatusNotFound, "project not found")
		return ws, id, false
	}
	return ws, id, h.RequireProjectVisible(w, r, workspace.String(), id)
}

func (h *Handler) workflowVersions(ctx context.Context, project pgtype.UUID) ([]workflowVersion, error) {
	rows, err := h.DB.Query(ctx, `SELECT version, steps, actor_id::text, created_at FROM zbs_workflow_version
		WHERE project_id = $1 ORDER BY version DESC LIMIT $2`, project, maxWorkflowVersions)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	versions := []workflowVersion{}
	for rows.Next() {
		var v workflowVersion
		var raw []byte
		if err := rows.Scan(&v.Version, &raw, &v.ActorID, &v.CreatedAt); err != nil {
			return nil, err
		}
		if err := json.Unmarshal(raw, &v.Steps); err != nil {
			return nil, err
		}
		versions = append(versions, v)
	}
	return versions, rows.Err()
}

// ListWorkflowProjects returns the allowlisted projects the caller can see.
func (h *Handler) ListWorkflowProjects(w http.ResponseWriter, r *http.Request) {
	ws, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		handler.WriteError(w, http.StatusNotFound, "workspace not found")
		return
	}
	hidden, ok := h.HiddenProjects(w, r, ws.String())
	if !ok {
		return
	}
	ids := []string{}
	for _, raw := range handler.ZBSWorkflowProjects() {
		project, err := uuid.Parse(raw)
		if err != nil {
			continue
		}
		id := pgtype.UUID{Bytes: project, Valid: true}
		if _, err := h.Queries.GetProjectInWorkspace(r.Context(), db.GetProjectInWorkspaceParams{ID: id, WorkspaceID: pgtype.UUID{Bytes: ws, Valid: true}}); err != nil {
			continue
		}
		if hidden.CanSeeProject(id) && canViewWorkflow(r.Header.Get("X-User-ID"), project.String()) {
			ids = append(ids, project.String())
		}
	}
	handler.WriteJSON(w, http.StatusOK, map[string]any{"project_ids": ids})
}

// GetWorkflow returns a project's workflow and its change history, newest first.
func (h *Handler) GetWorkflow(w http.ResponseWriter, r *http.Request) {
	_, project, ok := h.workflowProject(w, r)
	if !ok {
		return
	}
	versions, err := h.workflowVersions(r.Context(), project)
	if err != nil {
		handler.WriteError(w, http.StatusInternalServerError, "failed to load workflow")
		return
	}
	member, _ := middleware.MemberFromContext(r.Context())
	_, all := workflowAccess(r.Header.Get("X-User-ID"))
	handler.WriteJSON(w, http.StatusOK, map[string]any{
		"versions": versions,
		"can_edit": all && handler.IsWorkspaceAdmin(member.Role),
	})
}

// SaveWorkflow appends a new version. Changing an agent's model or thinking
// level needs the same permission as editing that agent.
func (h *Handler) SaveWorkflow(w http.ResponseWriter, r *http.Request) {
	workspace, project, ok := h.workflowProject(w, r)
	if !ok {
		return
	}
	user, ok := handler.RequireUserID(w, r)
	if !ok {
		return
	}
	if _, all := workflowAccess(user); !all {
		handler.WriteError(w, http.StatusForbidden, "you can only view this workflow")
		return
	}
	var req struct {
		BaseVersion int                       `json:"base_version"`
		Steps       []handler.ZBSWorkflowStep `json:"steps"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil || req.Steps == nil || len(req.Steps) > maxWorkflowSteps {
		handler.WriteError(w, http.StatusBadRequest, "invalid workflow")
		return
	}
	userID := pgtype.UUID{Bytes: uuid.MustParse(user), Valid: true}
	versions, err := h.workflowVersions(r.Context(), project)
	if err != nil {
		handler.WriteError(w, http.StatusInternalServerError, "failed to load workflow")
		return
	}
	current, previous := 0, map[string]handler.ZBSWorkflowStep{}
	if len(versions) > 0 {
		current = versions[0].Version
		for _, step := range versions[0].Steps {
			if step.AgentID != "" {
				previous[step.AgentID] = step
			}
		}
	}
	if req.BaseVersion != current {
		handler.WriteError(w, http.StatusConflict, "the workflow changed since you opened it")
		return
	}
	seen := map[string]bool{}
	changed := map[string]bool{}
	for i := range req.Steps {
		step := &req.Steps[i]
		step.Name, step.Model = strings.TrimSpace(step.Name), strings.TrimSpace(step.Model)
		step.Note, step.Label, step.ReturnLabel = strings.TrimSpace(step.Note), strings.TrimSpace(step.Label), strings.TrimSpace(step.ReturnLabel)
		if step.Kind == "" {
			step.Kind = "agent"
		}
		if step.Name == "" || len(step.Name) > 80 || len(step.Note) > 200 || len(step.Label) > 40 || len(step.ReturnLabel) > 40 {
			handler.WriteError(w, http.StatusBadRequest, "each step needs a short name")
			return
		}
		if step.Kind == "human" || step.Kind == "script" {
			if step.AgentID != "" || step.Model != "" || step.ThinkingLevel != "" {
				handler.WriteError(w, http.StatusBadRequest, "only agent steps take an agent or model")
				return
			}
			continue
		}
		agentID, err := uuid.Parse(step.AgentID)
		if step.Kind != "agent" || err != nil || seen[agentID.String()] || len(step.Model) > 200 ||
			!slices.Contains(workflowThinkingLevels, step.ThinkingLevel) {
			handler.WriteError(w, http.StatusBadRequest, "each agent step needs its own agent")
			return
		}
		step.AgentID = agentID.String()
		seen[step.AgentID] = true
		old := previous[step.AgentID]
		changed[step.AgentID] = step.Model != old.Model || step.ThinkingLevel != old.ThinkingLevel
		delete(previous, step.AgentID)
	}
	// Removing a step also drops its override.
	for agentID, old := range previous {
		changed[agentID] = old.Model != "" || old.ThinkingLevel != ""
	}
	for agentID, needsPermission := range changed {
		id := pgtype.UUID{Bytes: uuid.MustParse(agentID), Valid: true}
		if _, err := h.Queries.GetAgentInWorkspace(r.Context(), db.GetAgentInWorkspaceParams{ID: id, WorkspaceID: workspace}); err != nil {
			handler.WriteError(w, http.StatusBadRequest, "unknown agent in workflow")
			return
		}
		if needsPermission && !h.CanManageAgent(r.Context(), workspace, id, userID) {
			handler.WriteError(w, http.StatusForbidden, "you cannot change the model of an agent you do not manage")
			return
		}
	}
	raw, err := json.Marshal(req.Steps)
	if err != nil {
		handler.WriteError(w, http.StatusInternalServerError, "failed to save workflow")
		return
	}
	// The unique (project, version) index rejects a concurrent save.
	if _, err := h.DB.Exec(r.Context(), `INSERT INTO zbs_workflow_version (workspace_id, project_id, version, steps, actor_id)
		VALUES ($1, $2, $3, $4, $5)`, workspace, project, current+1, raw, user); err != nil {
		handler.WriteError(w, http.StatusConflict, "the workflow changed since you opened it")
		return
	}
	handler.WriteJSON(w, http.StatusOK, map[string]any{"version": current + 1})
}

// ListWorkflowTaskModels returns what each run of an issue was told to use.
func (h *Handler) ListWorkflowTaskModels(w http.ResponseWriter, r *http.Request) {
	workspace, err1 := uuid.Parse(chi.URLParam(r, "id"))
	issue, err2 := uuid.Parse(chi.URLParam(r, "issueId"))
	if err1 != nil || err2 != nil {
		handler.WriteError(w, http.StatusNotFound, "issue not found")
		return
	}
	id := pgtype.UUID{Bytes: issue, Valid: true}
	if !h.RequireIssueVisible(w, r, workspace.String(), id) {
		return
	}
	user := r.Header.Get("X-User-ID")
	if _, all := workflowAccess(user); !all {
		found, err := h.Queries.GetIssueInWorkspace(r.Context(), db.GetIssueInWorkspaceParams{ID: id, WorkspaceID: pgtype.UUID{Bytes: workspace, Valid: true}})
		if err != nil || !found.ProjectID.Valid || !canViewWorkflow(user, uuid.UUID(found.ProjectID.Bytes).String()) {
			handler.WriteError(w, http.StatusNotFound, "issue not found")
			return
		}
	}
	rows, err := h.DB.Query(r.Context(), `SELECT task_id::text, workflow_version, step_name, default_model, model, thinking_level, overridden, claimed_at
		FROM zbs_task_model WHERE issue_id = $1 AND workspace_id = $2 ORDER BY claimed_at LIMIT 500`,
		id, pgtype.UUID{Bytes: workspace, Valid: true})
	if err != nil {
		handler.WriteError(w, http.StatusInternalServerError, "failed to load run models")
		return
	}
	defer rows.Close()
	runs := []workflowTaskModel{}
	for rows.Next() {
		var m workflowTaskModel
		if err := rows.Scan(&m.TaskID, &m.WorkflowVersion, &m.StepName, &m.DefaultModel, &m.Model, &m.ThinkingLevel, &m.Overridden, &m.ClaimedAt); err != nil {
			handler.WriteError(w, http.StatusInternalServerError, "failed to load run models")
			return
		}
		runs = append(runs, m)
	}
	if rows.Err() != nil {
		handler.WriteError(w, http.StatusInternalServerError, "failed to load run models")
		return
	}
	handler.WriteJSON(w, http.StatusOK, map[string]any{"runs": runs})
}
