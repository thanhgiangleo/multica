package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// GuestAccessRevokedFailureReason is persisted onto every run cancelled
// because the guest grant (or the installation carrying it) was revoked.
const GuestAccessRevokedFailureReason = "guest_access_revoked"

const guestAccessRevokedErrorMessage = "Guest access was revoked; the run was stopped."

// GuestTaskCancelScope selects the guest runs CancelGuestTasks stops.
//
// WorkspaceID and InstallationID are required. A zero ShadowUserID selects
// every guest of the installation (installation uninstall). A nil
// MaxGeneration selects every grant generation; a single-guest revoke passes
// the generation it just tombstoned so a run admitted after a fast re-pair
// (a newer generation) is left alone.
type GuestTaskCancelScope struct {
	WorkspaceID    pgtype.UUID
	InstallationID pgtype.UUID
	ShadowUserID   pgtype.UUID
	MaxGeneration  *int64
}

func (s GuestTaskCancelScope) params() (db.ListCancellableGuestTaskIDsParams, error) {
	if !s.WorkspaceID.Valid {
		return db.ListCancellableGuestTaskIDsParams{}, errors.New("cancel guest tasks: workspace id is required")
	}
	if !s.InstallationID.Valid {
		return db.ListCancellableGuestTaskIDsParams{}, errors.New("cancel guest tasks: installation id is required")
	}
	p := db.ListCancellableGuestTaskIDsParams{
		WorkspaceID:    s.WorkspaceID,
		InstallationID: s.InstallationID,
		ShadowUserID:   s.ShadowUserID,
	}
	if s.MaxGeneration != nil {
		p.MaxGeneration = pgtype.Int8{Int64: *s.MaxGeneration, Valid: true}
	}
	return p, nil
}

// CancelGuestTasks best-effort cancels every non-terminal run admitted for the
// guest(s) in scope, after their grant has been revoked. Output of those runs
// is already suppressed by the generation fences at claim, task token and
// outbound delivery, so this only stops wasted work: queued/deferred rows never
// start, and a running row's daemon sees the cancellation on its next poll.
//
// Each row goes through CancelTaskWithResult — the same server-initiated path
// as CancelTaskWithReason — so it gets the chat-session lock and resume-pointer
// advance, agent status reconcile, task:cancelled broadcast and the finished
// notification. Channel-ingested guest messages are never deleted by that path.
//
// Idempotent: terminal rows are not selected, and a row that turned terminal
// between the read and its cancel is skipped. It continues past per-task
// failures and returns the rows it cancelled together with the joined errors.
func (s *TaskService) CancelGuestTasks(ctx context.Context, scope GuestTaskCancelScope) ([]db.AgentTaskQueue, error) {
	params, err := scope.params()
	if err != nil {
		return nil, err
	}
	ids, err := s.Queries.ListCancellableGuestTaskIDs(ctx, params)
	if err != nil {
		return nil, fmt.Errorf("list cancellable guest tasks: %w", err)
	}
	var (
		cancelled []db.AgentTaskQueue
		errs      []error
	)
	for _, id := range ids {
		result, err := s.CancelTaskWithResult(ctx, id, CancelTaskOptions{
			// No Multica client waits on this cancel, and channel-ingested
			// input is never restored as a draft anyway.
			ClientSupportsDraftRestore: true,
			ErrorMessage:               guestAccessRevokedErrorMessage,
			FailureReason:              GuestAccessRevokedFailureReason,
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("cancel guest task %s: %w", util.UUIDToString(id), err))
			continue
		}
		if isGuestRevokeCancellation(result.Task) {
			cancelled = append(cancelled, result.Task)
		}
	}
	if len(cancelled) > 0 {
		slog.Info("cancelled guest tasks after access revoke",
			"installation_id", util.UUIDToString(scope.InstallationID),
			"shadow_user_id", util.UUIDToString(scope.ShadowUserID),
			"count", len(cancelled))
	}
	return cancelled, errors.Join(errs...)
}

// isGuestRevokeCancellation reports whether a CancelTaskWithResult row was
// cancelled for a guest revoke. That call returns the existing row unchanged
// when it was already terminal (it completed or was cancelled for another
// reason in the meantime); those are not reported as cancelled here.
func isGuestRevokeCancellation(task db.AgentTaskQueue) bool {
	return task.Status == "cancelled" &&
		task.FailureReason.Valid &&
		task.FailureReason.String == GuestAccessRevokedFailureReason
}
