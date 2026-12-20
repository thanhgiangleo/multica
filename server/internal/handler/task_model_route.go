package handler

import (
	"encoding/json"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/pkg/agent"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

func (h *Handler) hydrateChatMessageModelRoutes(r *http.Request, sessionID pgtype.UUID, messageIDs []pgtype.UUID, responses []ChatMessageResponse) error {
	if len(messageIDs) == 0 {
		return nil
	}
	routes, err := h.Queries.ListChatMessageModelRoutes(r.Context(), db.ListChatMessageModelRoutesParams{ChatSessionID: sessionID, Column2: messageIDs})
	if err != nil {
		return err
	}
	byMessage := make(map[string]json.RawMessage, len(routes))
	for _, route := range routes {
		byMessage[uuidToString(route.MessageID)] = json.RawMessage(route.ZbsModelRoute)
	}
	for i := range responses {
		if responses[i].Role == "assistant" {
			responses[i].ModelRoute = byMessage[responses[i].ID]
		}
	}
	return nil
}

// ReportTaskModelRoute stores the latest observation, not a model-switch timeline.
func (h *Handler) ReportTaskModelRoute(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	task, workspaceID, ok := h.requireDaemonTaskAccessWithWorkspace(w, r, chi.URLParam(r, "taskId"))
	if !ok {
		return
	}
	var route agent.ModelRoute
	if err := json.NewDecoder(r.Body).Decode(&route); err != nil {
		writeError(w, http.StatusBadRequest, "invalid model route")
		return
	}
	route.Model = strings.TrimSpace(route.Model)
	route.ResponseModel = strings.TrimSpace(route.ResponseModel)
	route.Evidence = strings.TrimSpace(route.Evidence)
	if route.Model == "" || len(route.Model) > 256 || len(route.Requested) > 256 || len(route.ResponseModel) > 256 || (route.Evidence != "" && route.Evidence != "header" && route.Evidence != "response" && route.Evidence != "alias") || len(route.Thinking) > 64 || route.AttemptedFallbacks < 0 ||
		(route.Source != agent.ModelRouteSourceReported && route.Source != agent.ModelRouteSourceConfigured) ||
		(route.FallbackSource != "" && route.FallbackSource != "hermes" && route.FallbackSource != "litellm") {
		writeError(w, http.StatusBadRequest, "invalid model route")
		return
	}
	stored, _ := json.Marshal(route)
	if _, err := h.Queries.UpdateTaskModelRoute(r.Context(), db.UpdateTaskModelRouteParams{ID: task.ID, ZbsModelRoute: stored}); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to store model route")
		return
	}
	h.Bus.Publish(events.Event{
		Type: protocol.EventTaskUsage, WorkspaceID: workspaceID, ActorType: "system", TaskID: uuidToString(task.ID),
		Payload: map[string]string{"task_id": uuidToString(task.ID), "chat_session_id": uuidToString(task.ChatSessionID), "issue_id": uuidToString(task.IssueID)},
	})
	w.WriteHeader(http.StatusNoContent)
}
