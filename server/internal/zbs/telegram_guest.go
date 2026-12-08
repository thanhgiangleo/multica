package zbs

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

var telegramBotUsernamePattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{4,31}$`)

type telegramGuestInviteResponse struct {
	ID             string  `json:"id"`
	Alias          string  `json:"alias"`
	IssuedByUserID string  `json:"issued_by_user_id"`
	CreatedAt      string  `json:"created_at"`
	ExpiresAt      string  `json:"expires_at"`
	ConsumedAt     *string `json:"consumed_at"`
	RevokedAt      *string `json:"revoked_at"`
}

type telegramGuestGrantResponse struct {
	ShadowUserID        string  `json:"shadow_user_id"`
	Alias               string  `json:"alias"`
	TelegramUserID      string  `json:"telegram_user_id"`
	TelegramDisplayName string  `json:"telegram_display_name"`
	GrantGeneration     int64   `json:"grant_generation"`
	GrantedAt           string  `json:"granted_at"`
	RevokedAt           *string `json:"revoked_at"`
}

func guestTime(t pgtype.Timestamptz) *string {
	if !t.Valid {
		return nil
	}
	value := t.Time.UTC().Format(time.RFC3339)
	return &value
}

func guestInviteResponse(row db.TelegramGuestInvite) telegramGuestInviteResponse {
	return telegramGuestInviteResponse{
		ID: util.UUIDToString(row.ID), Alias: row.Alias,
		IssuedByUserID: util.UUIDToString(row.IssuedByUserID),
		CreatedAt:      row.CreatedAt.Time.UTC().Format(time.RFC3339),
		ExpiresAt:      row.ExpiresAt.Time.UTC().Format(time.RFC3339),
		ConsumedAt:     guestTime(row.ConsumedAt), RevokedAt: guestTime(row.RevokedAt),
	}
}

func guestGrantResponse(row db.TelegramGuestGrant) telegramGuestGrantResponse {
	return telegramGuestGrantResponse{
		ShadowUserID: util.UUIDToString(row.ShadowUserID), Alias: row.Alias,
		TelegramUserID: row.TelegramUserID, TelegramDisplayName: row.TelegramDisplayName,
		GrantGeneration: row.GrantGeneration,
		GrantedAt:       row.GrantedAt.Time.UTC().Format(time.RFC3339), RevokedAt: guestTime(row.RevokedAt),
	}
}

// telegramGuestOwner requires both workspace membership and ownership of the
// installation's agent, even if the caller is a workspace admin.
func (h *Handler) telegramGuestOwner(w http.ResponseWriter, r *http.Request) (db.ChannelInstallation, pgtype.UUID, bool) {
	if h.TelegramGuests == nil || h.TelegramInstall == nil {
		handler.WriteZBSFeatureDisabled(w, "telegram_not_configured", "telegram guest invitations are not configured")
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	// Backstop for the router's RequireHumanActor: a task token or cloud node
	// PAT acts as the runtime owner and must never manage guest access.
	if handler.IsMachineCredentialActor(r) {
		handler.WriteZBSError(w, http.StatusForbidden, "this endpoint is only available to human actors")
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	userID, ok := handler.RequireZBSUserID(w, r)
	if !ok {
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	ownerID, ok := handler.ParseZBSUUIDOrBadRequest(w, userID, "user id")
	if !ok {
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	workspaceID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "id"), "workspace id")
	if !ok {
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	installationID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "installationId"), "installation id")
	if !ok {
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	inst, err := h.TelegramInstall.GetInWorkspace(r.Context(), installationID, workspaceID)
	if errors.Is(err, telegram.ErrInstallationNotFound) {
		handler.WriteZBSError(w, http.StatusNotFound, "telegram installation not found")
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	if err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to load telegram installation")
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	agent, err := h.Queries.GetAgentInWorkspace(r.Context(), db.GetAgentInWorkspaceParams{ID: inst.AgentID, WorkspaceID: workspaceID})
	if err != nil {
		handler.WriteZBSError(w, http.StatusNotFound, "agent not found")
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	if agent.OwnerID != ownerID {
		handler.WriteZBSError(w, http.StatusForbidden, "agent owner required")
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	if _, err := h.Queries.GetMemberByUserAndWorkspace(r.Context(), db.GetMemberByUserAndWorkspaceParams{UserID: ownerID, WorkspaceID: workspaceID}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			handler.WriteZBSError(w, http.StatusForbidden, "agent owner membership required")
		} else {
			handler.WriteZBSError(w, http.StatusInternalServerError, "failed to check workspace membership")
		}
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	return inst, ownerID, true
}

// IssueTelegramGuestInvite returns raw code exactly once; list responses never
// expose it or its hash. Invitation redemption remains private-chat only.
func (h *Handler) IssueTelegramGuestInvite(w http.ResponseWriter, r *http.Request) {
	inst, ownerID, ok := h.telegramGuestOwner(w, r)
	if !ok {
		return
	}
	var request struct {
		Alias string `json:"alias"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil {
		handler.WriteZBSError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	username := telegram.DecodePublicConfig(inst.Config).BotUsername
	if !telegramBotUsernamePattern.MatchString(username) {
		handler.WriteZBSError(w, http.StatusServiceUnavailable, "telegram bot username unavailable")
		return
	}
	result, err := h.TelegramGuests.Issue(r.Context(), inst.ID, ownerID, request.Alias)
	if err != nil {
		switch {
		case errors.Is(err, telegram.ErrGuestInviteInvalid):
			handler.WriteZBSError(w, http.StatusBadRequest, "alias must be 1–80 characters")
		case errors.Is(err, telegram.ErrGuestOwnerRequired):
			handler.WriteZBSError(w, http.StatusForbidden, "agent owner required")
		case errors.Is(err, telegram.ErrGuestAgentNotShared):
			handler.WriteZBSErrorCode(w, http.StatusConflict, "agent_not_shared_with_workspace",
				"guests follow the agent's invocation permission: share this agent with the whole workspace before inviting guests")
		default:
			handler.WriteZBSError(w, http.StatusInternalServerError, "failed to issue guest invitation")
		}
		return
	}
	handler.WriteZBSJSON(w, http.StatusCreated, map[string]any{"invite": guestInviteResponse(result.Invite), "code": result.Code,
		"deep_link": "https://t.me/" + username + "?start=" + url.QueryEscape(result.Code)})
}

func (h *Handler) ListTelegramGuestInvites(w http.ResponseWriter, r *http.Request) {
	inst, _, ok := h.telegramGuestOwner(w, r)
	if !ok {
		return
	}
	rows, err := h.Queries.ListTelegramGuestInvites(r.Context(), db.ListTelegramGuestInvitesParams{InstallationID: inst.ID, WorkspaceID: inst.WorkspaceID})
	if err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to list guest invitations")
		return
	}
	invites := make([]telegramGuestInviteResponse, 0, len(rows))
	for _, row := range rows {
		invites = append(invites, guestInviteResponse(row))
	}
	handler.WriteZBSJSON(w, http.StatusOK, map[string]any{"invites": invites})
}

func (h *Handler) RevokeTelegramGuestInvite(w http.ResponseWriter, r *http.Request) {
	inst, ownerID, ok := h.telegramGuestOwner(w, r)
	if !ok {
		return
	}
	inviteID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "inviteId"), "invite id")
	if !ok {
		return
	}
	_, err := h.Queries.RevokeTelegramGuestInvite(r.Context(), db.RevokeTelegramGuestInviteParams{
		ID: inviteID, InstallationID: inst.ID, WorkspaceID: inst.WorkspaceID, RevokedByUserID: ownerID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		handler.WriteZBSError(w, http.StatusNotFound, "guest invitation not found")
		return
	}
	if err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to revoke guest invitation")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) ListTelegramGuests(w http.ResponseWriter, r *http.Request) {
	inst, _, ok := h.telegramGuestOwner(w, r)
	if !ok {
		return
	}
	rows, err := h.Queries.ListTelegramGuestGrants(r.Context(), db.ListTelegramGuestGrantsParams{InstallationID: inst.ID, WorkspaceID: inst.WorkspaceID})
	if err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to list guests")
		return
	}
	guests := make([]telegramGuestGrantResponse, 0, len(rows))
	for _, row := range rows {
		guests = append(guests, guestGrantResponse(row))
	}
	handler.WriteZBSJSON(w, http.StatusOK, map[string]any{"guests": guests})
}

func (h *Handler) RevokeTelegramGuest(w http.ResponseWriter, r *http.Request) {
	inst, ownerID, ok := h.telegramGuestOwner(w, r)
	if !ok {
		return
	}
	shadowID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "shadowUserId"), "shadow user id")
	if !ok {
		return
	}
	grant, err := h.Queries.RevokeTelegramGuestGrant(r.Context(), db.RevokeTelegramGuestGrantParams{
		InstallationID: inst.ID, WorkspaceID: inst.WorkspaceID, ShadowUserID: shadowID, RevokedByUserID: ownerID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		handler.WriteZBSError(w, http.StatusNotFound, "guest not found")
		return
	}
	if err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to revoke guest")
		return
	}
	// The tombstone has committed; stopping the guest's in-flight runs is
	// best effort on top of the claim/token/outbound generation fences.
	h.CancelRevokedGuestTasks(r, inst, grant.ShadowUserID, grant.GrantGeneration)
	w.WriteHeader(http.StatusNoContent)
}
