package lifecycle

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type installationRevoker struct {
	calls               []string
	fail                string
	installation, actor pgtype.UUID
}

func (r *installationRevoker) call(name string) error {
	r.calls = append(r.calls, name)
	if r.fail == name {
		return errors.New(name)
	}
	return nil
}
func (r *installationRevoker) RevokeOpenTelegramGuestInvitesForInstallation(_ context.Context, p db.RevokeOpenTelegramGuestInvitesForInstallationParams) error {
	r.installation, r.actor = p.InstallationID, p.RevokedByUserID
	return r.call("telegram invites")
}
func (r *installationRevoker) RevokeTelegramGuestGrantsForInstallation(_ context.Context, p db.RevokeTelegramGuestGrantsForInstallationParams) error {
	r.installation, r.actor = p.InstallationID, p.RevokedByUserID
	return r.call("telegram grants")
}
func (r *installationRevoker) RevokeOpenZaloGuestInvitesForInstallation(_ context.Context, p db.RevokeOpenZaloGuestInvitesForInstallationParams) error {
	r.installation, r.actor = p.InstallationID, p.RevokedByUserID
	return r.call("zalo invites")
}
func (r *installationRevoker) RevokeZaloGuestGrantsForInstallation(_ context.Context, p db.RevokeZaloGuestGrantsForInstallationParams) error {
	r.installation, r.actor = p.InstallationID, p.RevokedByUserID
	return r.call("zalo grants")
}
func TestRevokeInstallationGuestAccess(t *testing.T) {
	for _, tt := range []struct {
		channel, fail string
		want          []string
		hasError      bool
	}{
		{"telegram", "", []string{"telegram invites", "telegram grants"}, false},
		{"telegram", "telegram invites", []string{"telegram invites"}, true},
		{"zalo", "", []string{"zalo invites", "zalo grants"}, false},
		{"zalo", "zalo invites", []string{"zalo invites"}, true},
	} {
		t.Run(tt.channel+tt.fail, func(t *testing.T) {
			r := &installationRevoker{fail: tt.fail}
			id, actor := uuid(1), uuid(2)
			var err error
			if tt.channel == "telegram" {
				err = RevokeTelegramInstallationGuests(context.Background(), r, id, actor)
			} else {
				err = RevokeZaloInstallationGuests(context.Background(), r, id, actor)
			}
			if (err != nil) != tt.hasError {
				t.Fatalf("error = %v, want error %v", err, tt.hasError)
			}
			if len(r.calls) != len(tt.want) {
				t.Fatalf("calls = %v, want %v", r.calls, tt.want)
			}
			for i := range tt.want {
				if r.calls[i] != tt.want[i] {
					t.Fatalf("calls = %v, want %v", r.calls, tt.want)
				}
			}
			if r.installation != id || r.actor != actor {
				t.Fatalf("params = %v %v, want %v %v", r.installation, r.actor, id, actor)
			}
		})
	}
}
