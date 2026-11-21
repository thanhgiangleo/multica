package handler

import (
	"net/http"

	"github.com/jackc/pgx/v5/pgtype"
)

// The ZBS HTTP module reuses the API boundary's response and actor contracts.
func WriteZBSJSON(w http.ResponseWriter, status int, value any)       { writeJSON(w, status, value) }
func WriteZBSError(w http.ResponseWriter, status int, message string) { writeError(w, status, message) }
func WriteZBSErrorCode(w http.ResponseWriter, status int, code, message string) {
	writeErrorCode(w, status, code, message)
}
func WriteZBSFeatureDisabled(w http.ResponseWriter, code, message string) {
	writeFeatureDisabled(w, code, message)
}
func ParseZBSUUIDOrBadRequest(w http.ResponseWriter, value, name string) (pgtype.UUID, bool) {
	return parseUUIDOrBadRequest(w, value, name)
}
func RequireZBSUserID(w http.ResponseWriter, r *http.Request) (string, bool) {
	return requireUserID(w, r)
}
func IsMachineCredentialActor(r *http.Request) bool { return isMachineCredentialActor(r) }
func (h *Handler) PublishZBSEvent(eventType, workspaceID, actorType, actorID string, payload any) {
	h.publish(eventType, workspaceID, actorType, actorID, payload)
}
