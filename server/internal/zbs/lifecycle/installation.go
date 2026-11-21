package lifecycle

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgtype"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type TelegramInstallationGuestRevoker interface {
	RevokeOpenTelegramGuestInvitesForInstallation(context.Context, db.RevokeOpenTelegramGuestInvitesForInstallationParams) error
	RevokeTelegramGuestGrantsForInstallation(context.Context, db.RevokeTelegramGuestGrantsForInstallationParams) error
}

type ZaloInstallationGuestRevoker interface {
	RevokeOpenZaloGuestInvitesForInstallation(context.Context, db.RevokeOpenZaloGuestInvitesForInstallationParams) error
	RevokeZaloGuestGrantsForInstallation(context.Context, db.RevokeZaloGuestGrantsForInstallationParams) error
}

// RevokeTelegramInstallationGuests tombstones access inside the caller's transaction.
func RevokeTelegramInstallationGuests(ctx context.Context, q TelegramInstallationGuestRevoker, id, revokedBy pgtype.UUID) error {
	if err := q.RevokeOpenTelegramGuestInvitesForInstallation(ctx, db.RevokeOpenTelegramGuestInvitesForInstallationParams{InstallationID: id, RevokedByUserID: revokedBy}); err != nil {
		return fmt.Errorf("revoke telegram guest invites: %w", err)
	}
	if err := q.RevokeTelegramGuestGrantsForInstallation(ctx, db.RevokeTelegramGuestGrantsForInstallationParams{InstallationID: id, RevokedByUserID: revokedBy}); err != nil {
		return fmt.Errorf("revoke telegram guest grants: %w", err)
	}
	return nil
}

// RevokeZaloInstallationGuests tombstones access inside the caller's transaction.
func RevokeZaloInstallationGuests(ctx context.Context, q ZaloInstallationGuestRevoker, id, revokedBy pgtype.UUID) error {
	if err := q.RevokeOpenZaloGuestInvitesForInstallation(ctx, db.RevokeOpenZaloGuestInvitesForInstallationParams{InstallationID: id, RevokedByUserID: revokedBy}); err != nil {
		return fmt.Errorf("revoke zalo guest invites: %w", err)
	}
	if err := q.RevokeZaloGuestGrantsForInstallation(ctx, db.RevokeZaloGuestGrantsForInstallationParams{InstallationID: id, RevokedByUserID: revokedBy}); err != nil {
		return fmt.Errorf("revoke zalo guest grants: %w", err)
	}
	return nil
}
