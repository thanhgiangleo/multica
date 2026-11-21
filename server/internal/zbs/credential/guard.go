package credential

import (
	"context"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// ReservedEmail identifies addresses set aside for channel shadow accounts.
func ReservedEmail(email string) bool {
	return strings.HasSuffix(strings.ToLower(strings.TrimSpace(email)), "@channel.invalid")
}

// HumanAccount rejects a shadow account even when its credential predates the guard.
func HumanAccount(isShadow bool) bool { return !isShadow }

// UserLoader loads a user by id.
type UserLoader interface {
	GetUser(ctx context.Context, id pgtype.UUID) (db.User, error)
}

// ShadowStatus reports whether userID belongs to a non-human account. It fails
// closed: a lookup error reports a shadow and is returned unchanged, so callers
// keep their own status mapping (pgx.ErrNoRows for a missing user).
func ShadowStatus(ctx context.Context, q UserLoader, userID pgtype.UUID) (bool, error) {
	user, err := q.GetUser(ctx, userID)
	if err != nil {
		return true, err
	}
	return !HumanAccount(user.IsShadow), nil
}
