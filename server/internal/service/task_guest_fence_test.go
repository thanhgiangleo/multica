package service

import (
	"github.com/jackc/pgx/v5/pgtype"
	"testing"
)

func TestGuestTaskFenceRequiresCompleteGeneration(t *testing.T) {
	good := GuestTaskFence{InstallationID: pgtype.UUID{Bytes: [16]byte{1}, Valid: true}, ShadowUserID: pgtype.UUID{Bytes: [16]byte{2}, Valid: true}, Generation: 2}
	if !good.Valid() {
		t.Fatal("complete fence rejected")
	}
	for _, bad := range []GuestTaskFence{{}, {InstallationID: good.InstallationID, ShadowUserID: good.ShadowUserID}, {ShadowUserID: good.ShadowUserID, Generation: 2}, {InstallationID: good.InstallationID, Generation: 2}} {
		if bad.Valid() {
			t.Fatalf("incomplete fence accepted: %+v", bad)
		}
	}
}
