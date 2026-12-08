package guestpolicy

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// Grant pins a guest's admission to one installation and one grant generation.
type Grant struct {
	InstallationID pgtype.UUID
	ShadowUserID   pgtype.UUID
	Generation     int64
}

func (g Grant) Valid() bool {
	return g.InstallationID.Valid && g.ShadowUserID.Valid && g.Generation > 0
}

func ChannelAdmitsGuests(channelType string) bool {
	return channelType == "telegram" || channelType == "zalo"
}

type GrantReader interface {
	CheckTelegramGuestGrant(context.Context, db.CheckTelegramGuestGrantParams) (bool, error)
	CheckZaloGuestGrant(context.Context, db.CheckZaloGuestGrantParams) (bool, error)
}

// CheckGrant denies unrecognized channels even if an installation reports a grant.
func CheckGrant(ctx context.Context, q GrantReader, channelType string, g Grant) (bool, error) {
	if !g.Valid() {
		return false, nil
	}
	switch channelType {
	case "telegram":
		return q.CheckTelegramGuestGrant(ctx, db.CheckTelegramGuestGrantParams{
			InstallationID: g.InstallationID, ShadowUserID: g.ShadowUserID, GrantGeneration: g.Generation,
		})
	case "zalo":
		return q.CheckZaloGuestGrant(ctx, db.CheckZaloGuestGrantParams{
			InstallationID: g.InstallationID, ShadowUserID: g.ShadowUserID, GrantGeneration: g.Generation,
		})
	default:
		return false, nil
	}
}

type GrantLocker interface {
	LockTelegramGuestGrantForFence(context.Context, db.LockTelegramGuestGrantForFenceParams) (int64, error)
	LockZaloGuestGrantForFence(context.Context, db.LockZaloGuestGrantForFenceParams) (int64, error)
}

// LockGrant checks grant generation under the enqueue transaction lock.
// found=false covers missing and unknown grants, not database errors.
func LockGrant(ctx context.Context, q GrantLocker, channelType string, g Grant) (generation int64, found bool, err error) {
	if !g.Valid() {
		return 0, false, nil
	}
	switch channelType {
	case "telegram":
		generation, err = q.LockTelegramGuestGrantForFence(ctx, db.LockTelegramGuestGrantForFenceParams{
			InstallationID: g.InstallationID, ShadowUserID: g.ShadowUserID,
		})
	case "zalo":
		generation, err = q.LockZaloGuestGrantForFence(ctx, db.LockZaloGuestGrantForFenceParams{
			InstallationID: g.InstallationID, ShadowUserID: g.ShadowUserID,
		})
	default:
		return 0, false, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	return generation, err == nil, err
}
