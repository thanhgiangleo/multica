package guestpolicy

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
)

func TestChannelAdmitsGuests(t *testing.T) {
	for _, tc := range []struct {
		channel string
		want    bool
	}{{"telegram", true}, {"zalo", true}, {"slack", false}, {"", false}, {"Telegram", false}} {
		if got := ChannelAdmitsGuests(tc.channel); got != tc.want {
			t.Errorf("ChannelAdmitsGuests(%q) = %v, want %v", tc.channel, got, tc.want)
		}
	}
}

func TestUnknownChannelGrantIsInactiveWithoutQuery(t *testing.T) {
	grant := Grant{InstallationID: pgtype.UUID{Valid: true}, ShadowUserID: pgtype.UUID{Valid: true}, Generation: 1}
	if active, err := CheckGrant(context.Background(), nil, "slack", grant); active || err != nil {
		t.Fatalf("CheckGrant = %v, %v; want inactive without error", active, err)
	}
	if generation, found, err := LockGrant(context.Background(), nil, "slack", grant); generation != 0 || found || err != nil {
		t.Fatalf("LockGrant = %d, %v, %v; want not found without error", generation, found, err)
	}
}
