package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/service"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/taskfailure"
)

// guestGrantInactiveReason is the claim outcome for a channel guest task whose
// admitting grant was revoked or re-paired before delivery.
const guestGrantInactiveReason = "error_guest_grant_inactive"

// authorizeGuestClaimDelivery re-checks the guest grant snapshotted on a
// task's channel delivery inside the claim transaction. Tasks without a
// channel delivery, and member deliveries, pass.
func authorizeGuestClaimDelivery(ctx context.Context, qtx *db.Queries, taskID pgtype.UUID) error {
	delivery, err := qtx.GetChannelTaskDelivery(ctx, taskID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("load channel delivery for guest authorization: %w", err)
	}
	active, err := service.GuestTaskDeliveryActive(ctx, qtx, delivery)
	if err != nil {
		return fmt.Errorf("check guest delivery grant: %w", err)
	}
	if !active {
		return &service.ClaimDeliveryAuthzError{
			Reason: guestGrantInactiveReason,
			Detail: "Channel guest grant changed before delivery",
		}
	}
	return nil
}

// failInactiveGuestClaim settles a claimed guest task whose grant is no longer
// active through the shared pre-launch failure path.
func (h *Handler) failInactiveGuestClaim(ctx context.Context, task *db.AgentTaskQueue) *claimBuildFailure {
	return h.failClaimedTaskBeforeLaunch(
		ctx, task,
		"This channel guest no longer has access to this agent.",
		taskfailure.ReasonInvalidTaskIdentity,
		guestGrantInactiveReason, http.StatusForbidden, "Channel guest grant is inactive",
	)
}
