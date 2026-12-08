package credential

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestReservedEmail(t *testing.T) {
	for _, tc := range []struct {
		email string
		want  bool
	}{
		{"guest@channel.invalid", true}, {" GUEST@CHANNEL.INVALID ", true},
		{"user@example.com", false}, {"guest@channel.invalid.example", false},
	} {
		if got := ReservedEmail(tc.email); got != tc.want {
			t.Errorf("ReservedEmail(%q) = %v, want %v", tc.email, got, tc.want)
		}
	}
}

type fakeUserLoader struct {
	user db.User
	err  error
}

func (f fakeUserLoader) GetUser(context.Context, pgtype.UUID) (db.User, error) { return f.user, f.err }

func TestShadowStatusFailsClosed(t *testing.T) {
	lookupErr := errors.New("database down")
	for _, tc := range []struct {
		name       string
		loader     fakeUserLoader
		wantShadow bool
		wantErr    error
	}{
		{"human", fakeUserLoader{user: db.User{IsShadow: false}}, false, nil},
		{"shadow", fakeUserLoader{user: db.User{IsShadow: true}}, true, nil},
		{"missing user", fakeUserLoader{err: pgx.ErrNoRows}, true, pgx.ErrNoRows},
		{"lookup error", fakeUserLoader{err: lookupErr}, true, lookupErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shadow, err := ShadowStatus(context.Background(), tc.loader, pgtype.UUID{Valid: true})
			if shadow != tc.wantShadow || !errors.Is(err, tc.wantErr) {
				t.Fatalf("ShadowStatus = (%v, %v), want (%v, %v)", shadow, err, tc.wantShadow, tc.wantErr)
			}
		})
	}
}
