package middleware

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5"

	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/zbs/credential"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// rejectShadowCredential checks the current account on every credential path
// that has not already verified it: a PAT cache hit carries that verdict (see
// auth.PATCache.GetEntry) and skips this lookup. Production always wires queries;
// nil occurs only in parser-only tests that have no database.
//
// It fails closed: the request is never authenticated without a positive
// "real user" answer. A missing or shadow user is 401 (the credential is
// unusable). Any other lookup failure is 503 so clients retry instead of
// discarding a valid credential and logging the user out on a DB blip.
func rejectShadowCredential(w http.ResponseWriter, r *http.Request, queries *db.Queries, userID string) bool {
	if queries == nil {
		return false
	}
	id, err := util.ParseUUID(userID)
	if err != nil {
		writeError(w, http.StatusUnauthorized, "invalid token")
		return true
	}
	shadow, err := credential.ShadowStatus(r.Context(), queries, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			writeError(w, http.StatusUnauthorized, "invalid token")
			return true
		}
		slog.Warn("auth: user lookup unavailable", "path", r.URL.Path, "error", err)
		writeError(w, http.StatusServiceUnavailable, "authentication temporarily unavailable")
		return true
	}
	if shadow {
		writeError(w, http.StatusUnauthorized, "invalid token")
		return true
	}
	return false
}
