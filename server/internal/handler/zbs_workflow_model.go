package handler

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"slices"
	"strings"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// ZBSWorkflowStep is one box of a project's workflow, run by an agent, a human
// or a script. Only agent steps may name an agent, model or thinking level; an
// empty model or thinking level keeps the agent's own setting.
type ZBSWorkflowStep struct {
	Kind          string `json:"kind"`
	Name          string `json:"name"`
	Note          string `json:"note"`
	AgentID       string `json:"agent_id"`
	Model         string `json:"model"`
	ThinkingLevel string `json:"thinking_level"`
	// Label names the hand-off into this step, ReturnLabel the way back to the
	// previous one, and Parallel puts the step in the previous step's stage.
	Label       string `json:"label"`
	ReturnLabel string `json:"return_label"`
	Parallel    bool   `json:"parallel"`
}

// ZBSWorkflowProjects is the allowlist of projects that may use workflows,
// from MULTICA_ZBS_WORKFLOW_PROJECTS. Unset means none.
func ZBSWorkflowProjects() []string {
	ids := []string{}
	for _, id := range strings.Split(os.Getenv("MULTICA_ZBS_WORKFLOW_PROJECTS"), ",") {
		if id = strings.ToLower(strings.TrimSpace(id)); id != "" {
			ids = append(ids, id)
		}
	}
	return ids
}

// zbsApplyWorkflowModel gives a run the model its project's workflow asks of
// this agent, without touching the agent. The first claim records the choice and
// later claims of the same run reuse it, so editing a workflow never changes a
// run that already started. Any failure keeps the agent's default.
func (h *Handler) zbsApplyWorkflowModel(ctx context.Context, task *db.AgentTaskQueue, agent *TaskAgentData) {
	if h.DB == nil || !task.IssueID.Valid {
		return
	}
	var model, thinking string
	err := h.DB.QueryRow(ctx, `SELECT model, thinking_level FROM zbs_task_model WHERE task_id = $1`, task.ID).Scan(&model, &thinking)
	if err == nil {
		agent.Model, agent.ThinkingLevel = model, thinking
		return
	}
	if !isNotFound(err) {
		slog.Warn("zbs workflow: read run model", "task_id", uuidToString(task.ID), "error", err)
		return
	}
	var (
		raw       []byte
		version   int
		projectID string
		workspace string
	)
	err = h.DB.QueryRow(ctx, `SELECT v.steps, v.version, v.project_id::text, v.workspace_id::text
		FROM issue i JOIN zbs_workflow_version v ON v.project_id = i.project_id AND v.workspace_id = i.workspace_id
		WHERE i.id = $1 ORDER BY v.version DESC LIMIT 1`, task.IssueID).Scan(&raw, &version, &projectID, &workspace)
	if err != nil {
		if !isNotFound(err) {
			slog.Warn("zbs workflow: read workflow", "task_id", uuidToString(task.ID), "error", err)
		}
		return
	}
	if !slices.Contains(ZBSWorkflowProjects(), projectID) {
		return
	}
	var steps []ZBSWorkflowStep
	if err := json.Unmarshal(raw, &steps); err != nil {
		slog.Warn("zbs workflow: decode steps", "project_id", projectID, "error", err)
		return
	}
	for _, step := range steps {
		if step.AgentID != uuidToString(task.AgentID) {
			continue
		}
		model, thinking = agent.Model, agent.ThinkingLevel
		if step.Model != "" {
			model = step.Model
		}
		if step.ThinkingLevel != "" {
			thinking = step.ThinkingLevel
		}
		_, err := h.DB.Exec(ctx, `INSERT INTO zbs_task_model
			(workspace_id, task_id, issue_id, project_id, agent_id, workflow_version, step_name, default_model, model, thinking_level, overridden)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11) ON CONFLICT (task_id) DO NOTHING`,
			workspace, task.ID, task.IssueID, projectID, task.AgentID, version, step.Name, agent.Model, model, thinking,
			step.Model != "" || step.ThinkingLevel != "")
		if err != nil {
			// Without a record the run cannot be audited, so keep the default.
			slog.Warn("zbs workflow: record run model", "task_id", uuidToString(task.ID), "error", err)
			return
		}
		agent.Model, agent.ThinkingLevel = model, thinking
		return
	}
}
