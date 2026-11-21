package handler

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/zbs/guestpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// CancelRevokedGuestTasks stops the queued/running work a just-revoked guest
// grant had admitted, up to the revoked generation. Shared by the Telegram and
// Zalo revoke handlers. It never fails the revoke: the grant tombstone has
// already committed and the generation fences suppress any late output, so an
// error is only logged. The request context's cancellation is detached so a
// client hanging up right after the tombstone does not abort the cleanup.
func (h *Handler) CancelRevokedGuestTasks(r *http.Request, inst db.ChannelInstallation, shadowUserID pgtype.UUID, generation int64) {
	if h.TaskService == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), guestRevokeCancelTimeout)
	defer cancel()
	if _, err := h.TaskService.CancelGuestTasks(ctx, service.GuestTaskCancelScope{
		WorkspaceID:    inst.WorkspaceID,
		InstallationID: inst.ID,
		ShadowUserID:   shadowUserID,
		MaxGeneration:  &generation,
	}); err != nil {
		slog.Warn("guest revoke: best-effort task cancellation failed",
			"installation_id", uuidToString(inst.ID),
			"shadow_user_id", uuidToString(shadowUserID),
			"error", err)
	}
}

// CancelUninstalledGuestTasks stops every guest run of an installation after
// its uninstall commits. Uninstall already tombstoned every grant, so all
// generations of all guests are in scope. Best effort, like a single revoke.
func (h *Handler) CancelUninstalledGuestTasks(r *http.Request, workspaceID, installationID pgtype.UUID) {
	if h.TaskService == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), guestRevokeCancelTimeout)
	defer cancel()
	if _, err := h.TaskService.CancelGuestTasks(ctx, service.GuestTaskCancelScope{
		WorkspaceID:    workspaceID,
		InstallationID: installationID,
	}); err != nil {
		slog.Warn("installation revoke: best-effort guest task cancellation failed",
			"installation_id", uuidToString(installationID),
			"error", err)
	}
}

const guestRevokeCancelTimeout = 30 * time.Second

// cancelRevokedGuestGrantTasks stops runs admitted under grants revoked by an
// owner departure. Best effort, like a single guest revoke: the generation
// fences at claim, task token and outbound already suppress their output.
func (h *Handler) cancelRevokedGuestGrantTasks(ctx context.Context, workspaceID pgtype.UUID, grants []guestpolicy.Grant) {
	if h.TaskService == nil || len(grants) == 0 {
		return
	}
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), guestRevokeCancelTimeout)
	defer cancel()
	for _, g := range grants {
		generation := g.Generation
		if _, err := h.TaskService.CancelGuestTasks(cctx, service.GuestTaskCancelScope{
			WorkspaceID:    workspaceID,
			InstallationID: g.InstallationID,
			ShadowUserID:   g.ShadowUserID,
			MaxGeneration:  &generation,
		}); err != nil {
			slog.Warn("member revoke: best-effort guest task cancellation failed",
				"installation_id", uuidToString(g.InstallationID),
				"shadow_user_id", uuidToString(g.ShadowUserID),
				"error", err)
		}
	}
}
