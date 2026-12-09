package handler

import (
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
)

type terminalStatusResponse struct {
	Enabled bool   `json:"enabled"`
	Label   string `json:"label"`
}

// GetTerminalStatus reports whether a live terminal target is configured.
// Route guard: workspace owner, human actor.
func (h *Handler) GetTerminalStatus(w http.ResponseWriter, r *http.Request) {
	if !h.Terminal.Enabled() {
		writeJSON(w, http.StatusOK, terminalStatusResponse{})
		return
	}
	writeJSON(w, http.StatusOK, terminalStatusResponse{Enabled: true, Label: h.Terminal.Label()})
}

// CreateTerminalTicket mints a short-lived single-use ticket for the terminal
// WebSocket. Route guard: workspace owner, human actor.
func (h *Handler) CreateTerminalTicket(w http.ResponseWriter, r *http.Request) {
	if !h.Terminal.Enabled() {
		writeError(w, http.StatusNotFound, "terminal is not configured")
		return
	}
	userID, ok := requireUserID(w, r)
	if !ok {
		return
	}
	workspaceID := chi.URLParam(r, "id")
	id, err := h.Terminal.IssueTicket(userID, workspaceID)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to create ticket")
		return
	}
	slog.Info("terminal: ticket issued", "user_id", userID, "workspace_id", workspaceID)
	writeJSON(w, http.StatusOK, map[string]string{"ticket": id})
}

// TerminalWebSocket upgrades to the SSH console. The ticket is the credential.
func (h *Handler) TerminalWebSocket(w http.ResponseWriter, r *http.Request) {
	h.Terminal.HandleWebSocket(w, r, r.URL.Query().Get("workspace_id"))
}
