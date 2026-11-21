package handler

import (
	"errors"
	"net/http"

	"github.com/jackc/pgx/v5"

	"github.com/multica-ai/multica/server/internal/auth"
	"github.com/multica-ai/multica/server/internal/zbs/credential"
)

// requireNonShadowUser keeps human tokens from being issued or extended for a
// channel shadow account.
func (h *Handler) requireNonShadowUser(w http.ResponseWriter, r *http.Request, userID string) bool {
	shadow, err := credential.ShadowStatus(r.Context(), h.Queries, parseUUID(userID))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			writeError(w, http.StatusUnauthorized, "user not found")
		} else {
			writeError(w, http.StatusInternalServerError, "failed to look up user")
		}
		return false
	}
	if shadow {
		writeError(w, http.StatusForbidden, auth.TemporarilyDisabledUserError)
		return false
	}
	return true
}
