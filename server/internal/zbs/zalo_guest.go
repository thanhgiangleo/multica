package zbs

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/zbs/zalo"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type zaloGuestInviteResponse struct {
	ID             string  `json:"id"`
	Alias          string  `json:"alias"`
	IssuedByUserID string  `json:"issued_by_user_id"`
	CreatedAt      string  `json:"created_at"`
	ExpiresAt      string  `json:"expires_at"`
	ConsumedAt     *string `json:"consumed_at"`
	RevokedAt      *string `json:"revoked_at"`
}

type zaloGuestGrantResponse struct {
	ShadowUserID    string  `json:"shadow_user_id"`
	Alias           string  `json:"alias"`
	ZaloUserID      string  `json:"zalo_user_id"`
	ZaloDisplayName string  `json:"zalo_display_name"`
	GrantGeneration int64   `json:"grant_generation"`
	GrantedAt       string  `json:"granted_at"`
	RevokedAt       *string `json:"revoked_at"`
}

func zaloGuestTime(t pgtype.Timestamptz) *string {
	if !t.Valid {
		return nil
	}
	value := t.Time.UTC().Format(time.RFC3339)
	return &value
}

func toZaloGuestInviteResponse(row db.ZaloGuestInvite) zaloGuestInviteResponse {
	return zaloGuestInviteResponse{
		ID: util.UUIDToString(row.ID), Alias: row.Alias,
		IssuedByUserID: util.UUIDToString(row.IssuedByUserID),
		CreatedAt:      row.CreatedAt.Time.UTC().Format(time.RFC3339),
		ExpiresAt:      row.ExpiresAt.Time.UTC().Format(time.RFC3339),
		ConsumedAt:     zaloGuestTime(row.ConsumedAt), RevokedAt: zaloGuestTime(row.RevokedAt),
	}
}

func toZaloGuestGrantResponse(row db.ZaloGuestGrant) zaloGuestGrantResponse {
	return zaloGuestGrantResponse{
		ShadowUserID: util.UUIDToString(row.ShadowUserID), Alias: row.Alias,
		ZaloUserID: row.ZaloUserID, ZaloDisplayName: row.ZaloDisplayName,
		GrantGeneration: row.GrantGeneration,
		GrantedAt:       row.GrantedAt.Time.UTC().Format(time.RFC3339), RevokedAt: zaloGuestTime(row.RevokedAt),
	}
}

// zaloGuestOwner requires both workspace membership and ownership of the
// installation's agent, even if the caller is a workspace admin.
func (h *Handler) zaloGuestOwner(w http.ResponseWriter, r *http.Request) (db.ChannelInstallation, pgtype.UUID, bool) {
	if h.ZaloGuests == nil || h.ZaloInstall == nil {
		handler.WriteZBSFeatureDisabled(w, "zalo_not_configured", "zalo guest invitations are not configured")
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
	inst, err := h.ZaloInstall.GetInWorkspace(r.Context(), installationID, workspaceID)
	if errors.Is(err, zalo.ErrInstallationNotFound) {
		handler.WriteZBSError(w, http.StatusNotFound, "zalo installation not found")
		return db.ChannelInstallation{}, pgtype.UUID{}, false
	}
	if err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to load zalo installation")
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

// IssueZaloGuestInvite returns raw code exactly once; list responses never
// expose it or its hash. Invitation redemption remains private-chat only.
func (h *Handler) IssueZaloGuestInvite(w http.ResponseWriter, r *http.Request) {
	inst, ownerID, ok := h.zaloGuestOwner(w, r)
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
	result, err := h.ZaloGuests.Issue(r.Context(), inst.ID, ownerID, request.Alias)
	if err != nil {
		switch {
		case errors.Is(err, zalo.ErrGuestInviteInvalid):
			handler.WriteZBSError(w, http.StatusBadRequest, "alias must be 1–80 characters")
		case errors.Is(err, zalo.ErrGuestOwnerRequired):
			handler.WriteZBSError(w, http.StatusForbidden, "agent owner required")
		case errors.Is(err, zalo.ErrGuestAgentNotShared):
			handler.WriteZBSErrorCode(w, http.StatusConflict, "agent_not_shared_with_workspace",
				"guests follow the agent's invocation permission: share this agent with the whole workspace before inviting guests")
		default:
			handler.WriteZBSError(w, http.StatusInternalServerError, "failed to issue guest invitation")
		}
		return
	}
	handler.WriteZBSJSON(w, http.StatusCreated, map[string]any{"invite": toZaloGuestInviteResponse(result.Invite), "code": result.Code})
}

// SetZaloShareLink stores the bot's https://zalo.me/<id> chat link, shown to
// guests next to a fresh invite. Only the agent owner may change it, like the
// invites it accompanies. An empty value clears it.
func (h *Handler) SetZaloShareLink(w http.ResponseWriter, r *http.Request) {
	inst, _, ok := h.zaloGuestOwner(w, r)
	if !ok {
		return
	}
	var request struct {
		ShareLink string `json:"share_link"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&request); err != nil {
		handler.WriteZBSError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	updated, err := h.ZaloInstall.SetShareLink(r.Context(), inst.ID, inst.WorkspaceID, request.ShareLink)
	switch {
	case errors.Is(err, zalo.ErrInvalidShareLink):
		handler.WriteZBSError(w, http.StatusBadRequest, "share link must look like https://zalo.me/<bot id>")
		return
	case errors.Is(err, zalo.ErrInstallationNotFound):
		handler.WriteZBSError(w, http.StatusNotFound, "zalo installation not found")
		return
	case err != nil:
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to save share link")
		return
	}
	handler.WriteZBSJSON(w, http.StatusOK, map[string]any{"installation": zaloInstallationToResponse(updated)})
}

func (h *Handler) ListZaloGuestInvites(w http.ResponseWriter, r *http.Request) {
	inst, _, ok := h.zaloGuestOwner(w, r)
	if !ok {
		return
	}
	rows, err := h.Queries.ListZaloGuestInvites(r.Context(), db.ListZaloGuestInvitesParams{InstallationID: inst.ID, WorkspaceID: inst.WorkspaceID})
	if err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to list guest invitations")
		return
	}
	invites := make([]zaloGuestInviteResponse, 0, len(rows))
	for _, row := range rows {
		invites = append(invites, toZaloGuestInviteResponse(row))
	}
	handler.WriteZBSJSON(w, http.StatusOK, map[string]any{"invites": invites})
}

func (h *Handler) RevokeZaloGuestInvite(w http.ResponseWriter, r *http.Request) {
	inst, ownerID, ok := h.zaloGuestOwner(w, r)
	if !ok {
		return
	}
	inviteID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "inviteId"), "invite id")
	if !ok {
		return
	}
	_, err := h.Queries.RevokeZaloGuestInvite(r.Context(), db.RevokeZaloGuestInviteParams{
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

func (h *Handler) ListZaloGuests(w http.ResponseWriter, r *http.Request) {
	inst, _, ok := h.zaloGuestOwner(w, r)
	if !ok {
		return
	}
	rows, err := h.Queries.ListZaloGuestGrants(r.Context(), db.ListZaloGuestGrantsParams{InstallationID: inst.ID, WorkspaceID: inst.WorkspaceID})
	if err != nil {
		handler.WriteZBSError(w, http.StatusInternalServerError, "failed to list guests")
		return
	}
	guests := make([]zaloGuestGrantResponse, 0, len(rows))
	for _, row := range rows {
		guests = append(guests, toZaloGuestGrantResponse(row))
	}
	handler.WriteZBSJSON(w, http.StatusOK, map[string]any{"guests": guests})
}

func (h *Handler) RevokeZaloGuest(w http.ResponseWriter, r *http.Request) {
	inst, ownerID, ok := h.zaloGuestOwner(w, r)
	if !ok {
		return
	}
	shadowID, ok := handler.ParseZBSUUIDOrBadRequest(w, chi.URLParam(r, "shadowUserId"), "shadow user id")
	if !ok {
		return
	}
	grant, err := h.Queries.RevokeZaloGuestGrant(r.Context(), db.RevokeZaloGuestGrantParams{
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
