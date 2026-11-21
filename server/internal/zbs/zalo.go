package zbs

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/zbs/zalo"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

// ZaloInstallationResponse is the wire shape for a Zalo installation
// row. The encrypted bot token in config is intentionally absent — it is
// server-internal. WS lease columns are runtime state, not API surface.
type ZaloInstallationResponse struct {
	ID              string `json:"id"`
	WorkspaceID     string `json:"workspace_id"`
	AgentID         string `json:"agent_id"`
	BotID           string `json:"bot_id"`
	BotName         string `json:"bot_name"`
	AccountName     string `json:"account_name"`
	ShareLink       string `json:"share_link"`
	InstallerUserID string `json:"installer_user_id"`
	Status          string `json:"status"`
	InstalledAt     string `json:"installed_at"`
	CreatedAt       string `json:"created_at"`
	UpdatedAt       string `json:"updated_at"`
}

func zaloInstallationToResponse(row db.ChannelInstallation) ZaloInstallationResponse {
	info := zalo.DecodePublicConfig(row.Config)
	return ZaloInstallationResponse{
		ID:              util.UUIDToString(row.ID),
		WorkspaceID:     util.UUIDToString(row.WorkspaceID),
		AgentID:         util.UUIDToString(row.AgentID),
		BotID:           info.BotID,
		BotName:         info.BotName,
		AccountName:     info.AccountName,
		ShareLink:       info.ShareLink,
		InstallerUserID: util.UUIDToString(row.InstallerUserID),
		Status:          row.Status,
		InstalledAt:     row.InstalledAt.Time.UTC().Format(time.RFC3339),
		CreatedAt:       row.CreatedAt.Time.UTC().Format(time.RFC3339),
		UpdatedAt:       row.UpdatedAt.Time.UTC().Format(time.RFC3339),
	}
}

// ListZaloInstallations (GET /api/workspaces/{id}/zalo/installations)
// is member-visible so the Integrations tab renders for non-admins. Response
// flags mirror Slack: configured = at-rest key set; install_supported is true
// whenever configured (paste-a-token needs no hosted credential).
func (h *Handler) ListZaloInstallations(w http.ResponseWriter, r *http.Request) {
	if h.ZaloInstall == nil {
		handler.WriteZBSJSON(w, http.StatusOK, map[string]any{
			"installations":     []ZaloInstallationResponse{},
			"configured":        false,
			"install_supported": false,
		})
		return
	}
	wsUUID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "id"), "workspace id")
	if !ok {
		return
	}
	rows, err := h.ZaloInstall.ListByWorkspace(r.Context(), wsUUID)
	if err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to list zalo installations")
		return
	}
	out := make([]ZaloInstallationResponse, 0, len(rows))
	for _, row := range rows {
		out = append(out, zaloInstallationToResponse(row))
	}
	handler.WriteZBSJSON(w, http.StatusOK, map[string]any{
		"installations":     out,
		"configured":        true,
		"install_supported": true,
	})
}

// RegisterZaloRequest is the body for a bot install: the bot token supplied by the administrator.
type RegisterZaloRequest struct {
	BotToken string `json:"bot_token"`
}

// RegisterZaloBot (POST /api/workspaces/{id}/zalo/install?agent_id=…)
// installs a user-supplied Zalo bot for an agent. Admin-only at the
// router. Mirrors RegisterSlackBYO.
func (h *Handler) RegisterZaloBot(w http.ResponseWriter, r *http.Request) {
	if h.ZaloInstall == nil {
		handler.WriteZBSFeatureDisabled(w, "zalo_not_configured", "zalo integration not enabled")
		return
	}
	userID, ok := handler.RequireZBSUserID(w, r)
	if !ok {
		return
	}
	wsUUID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "id"), "workspace id")
	if !ok {
		return
	}
	agentIDStr := strings.TrimSpace(r.URL.Query().Get("agent_id"))
	if agentIDStr == "" {
		handler.WriteZBSError(w, http.StatusBadRequest, "agent_id is required")
		return
	}
	agentUUID, ok := handler.ParseZBSUUIDOrBadRequest(w, agentIDStr, "agent_id")
	if !ok {
		return
	}
	// Ownership pre-check at the boundary so a wrong agent_id is a clear 404.
	if _, err := h.Queries.GetAgentInWorkspace(r.Context(), db.GetAgentInWorkspaceParams{
		ID:          agentUUID,
		WorkspaceID: wsUUID,
	}); err != nil {
		handler.WriteZBSError(w, http.StatusNotFound, "agent not found in this workspace")
		return
	}
	initiatorUUID, ok := handler.ParseZBSUUIDOrBadRequest(w, userID, "user id")
	if !ok {
		return
	}
	var body RegisterZaloRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		handler.WriteZBSError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	row, err := h.ZaloInstall.Register(r.Context(), zalo.RegisterParams{
		WorkspaceID: wsUUID,
		AgentID:     agentUUID,
		InitiatorID: initiatorUUID,
		BotToken:    body.BotToken,
	})
	if err != nil {
		switch {
		case errors.Is(err, zalo.ErrInvalidBotToken):
			handler.WriteZBSError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, zalo.ErrCredentialsRejected):
			handler.WriteZBSError(w, http.StatusBadRequest, "Zalo rejected this bot token — verify bot token and try again")
		case errors.Is(err, zalo.ErrCredentialsUnverifiable):
			handler.WriteZBSError(w, http.StatusServiceUnavailable, "could not reach Zalo to verify this bot — check the server network or proxy and try again; the token was not saved")
		case errors.Is(err, zalo.ErrBotOwnedBySameWorkspace):
			handler.WriteZBSError(w, http.StatusConflict, "this Zalo bot is already connected to another agent in this workspace — disconnect it there first, then connect it here")
		case errors.Is(err, zalo.ErrBotOwnedByArchivedAgent):
			handler.WriteZBSError(w, http.StatusConflict, "this Zalo bot is connected to an archived agent in this workspace — restore that agent, or disconnect its bot, before connecting it here")
		case errors.Is(err, zalo.ErrBotOwnedByAnotherWorkspace):
			handler.WriteZBSError(w, http.StatusConflict, "this Zalo bot is already connected to a different Multica workspace — disconnect it there before connecting it here")
		case errors.Is(err, zalo.ErrWebhookConfigured):
			handler.WriteZBSError(w, http.StatusBadRequest, "this Zalo bot has a webhook configured — remove the webhook before connecting it with long polling")
		default:
			handler.WriteZBSError(w, http.StatusInternalServerError, "could not save this Zalo bot — something went wrong on the server; the token was not saved")
		}
		return
	}
	// Broadcast so every open client invalidates its installations query and
	// shows the new bot — matching the Slack install semantics.
	h.PublishZBSEvent(protocol.EventZaloInstallationCreated, util.UUIDToString(row.WorkspaceID), "user", userID, map[string]any{
		"id": util.UUIDToString(row.ID),
	})
	handler.WriteZBSJSON(w, http.StatusOK, zaloInstallationToResponse(row))
}

// RevokeZaloInstallation (DELETE /api/workspaces/{id}/zalo/installations/{installationId})
// flips status to 'revoked'. Admin-only at the router. The row is preserved
// for audit and chat history stays in Multica; a re-install (re-pasting the
// bot's token) flips status back to 'active'.
func (h *Handler) RevokeZaloInstallation(w http.ResponseWriter, r *http.Request) {
	if h.ZaloInstall == nil {
		handler.WriteZBSFeatureDisabled(w, "zalo_not_configured", "zalo integration not configured")
		return
	}
	userID, ok := handler.RequireZBSUserID(w, r)
	if !ok {
		return
	}
	wsUUID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "id"), "workspace id")
	if !ok {
		return
	}
	instUUID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "installationId"), "installation id")
	if !ok {
		return
	}
	// Workspace-scoped lookup so one workspace cannot revoke another's
	// installation by guessing the UUID.
	if _, err := h.ZaloInstall.GetInWorkspace(r.Context(), instUUID, wsUUID); err != nil {
		if errors.Is(err, zalo.ErrInstallationNotFound) {
			handler.WriteZBSError(w, http.StatusNotFound, "zalo installation not found")
			return
		}
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to load installation")
		return
	}
	revokerUUID, ok := handler.ParseZBSUUIDOrBadRequest(w, userID, "user id")
	if !ok {
		return
	}
	if err := h.ZaloInstall.Revoke(r.Context(), instUUID, revokerUUID); err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to revoke installation")
		return
	}
	h.CancelUninstalledGuestTasks(r, wsUUID, instUUID)
	h.PublishZBSEvent(protocol.EventZaloInstallationRevoked, util.UUIDToString(wsUUID), "user", userID, map[string]any{
		"id": util.UUIDToString(instUUID),
	})
	w.WriteHeader(http.StatusNoContent)
}

// RedeemZaloBindingTokenRequest carries the raw token from the bot's
// "link your account" prompt.
type RedeemZaloBindingTokenRequest struct {
	Token string `json:"token"`
}

// RedeemZaloBindingTokenResponse echoes the bound identifiers so the
// frontend can confirm without a second fetch.
type RedeemZaloBindingTokenResponse struct {
	WorkspaceID    string `json:"workspace_id"`
	InstallationID string `json:"installation_id"`
	ZaloUserID     string `json:"zalo_user_id"`
}

// RedeemZaloBindingToken (POST /api/zalo/binding/redeem) binds the
// Zalo user id carried by the token to the logged-in Multica user. The
// redeemer's identity comes from the session, not the token. Status codes
// mirror the Slack redeem handler.
func (h *Handler) RedeemZaloBindingToken(w http.ResponseWriter, r *http.Request) {
	if h.ZaloBindingTokens == nil {
		handler.WriteZBSFeatureDisabled(w, "zalo_not_configured", "zalo integration not configured")
		return
	}
	userID, ok := handler.RequireZBSUserID(w, r)
	if !ok {
		return
	}
	var req RedeemZaloBindingTokenRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		handler.WriteZBSError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if req.Token == "" {
		handler.WriteZBSError(w, http.StatusBadRequest, "token is required")
		return
	}
	userUUID, ok := handler.ParseZBSUUIDOrBadRequest(w, userID, "user id")
	if !ok {
		return
	}
	redeemed, err := h.ZaloBindingTokens.RedeemAndBind(r.Context(), req.Token, userUUID)
	if err != nil {
		switch {
		case errors.Is(err, zalo.ErrBindingTokenInvalid):
			handler.WriteZBSError(w, http.StatusGone, "binding token invalid or expired")
		case errors.Is(err, zalo.ErrBindingAlreadyAssigned):
			handler.WriteZBSError(w, http.StatusConflict, "this Zalo account is already bound to a different Multica user")
		case errors.Is(err, zalo.ErrBindingNotWorkspaceMember):
			handler.WriteZBSError(w, http.StatusForbidden, "binding refused (are you a workspace member?)")
		case errors.Is(err, zalo.ErrBindingNotAllowed):
			handler.WriteZBSError(w, http.StatusForbidden, "you do not have permission to use this agent")
		default:
			handler.WriteZBSError(w, http.StatusInternalServerError, "failed to redeem token")
		}
		return
	}
	handler.WriteZBSJSON(w, http.StatusOK, RedeemZaloBindingTokenResponse{
		WorkspaceID:    util.UUIDToString(redeemed.WorkspaceID),
		InstallationID: util.UUIDToString(redeemed.InstallationID),
		ZaloUserID:     redeemed.ZaloUserID,
	})
}
