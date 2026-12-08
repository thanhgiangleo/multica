package chatpolicy

import (
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// Reader is an HTTP chat actor. Owner visibility is human-only, and task-token
// actors are pinned to the chat session of their own task.
type Reader struct {
	UserID        string
	Human         bool
	TaskBound     bool
	TaskSessionID pgtype.UUID
}

type Access int

const (
	Denied Access = iota
	// AsCreator still requires the private-agent access check.
	AsCreator
	// AsOwner is the read-only current-agent-owner view.
	AsOwner
)

func (r Reader) OwnsTaskSession(sessionID pgtype.UUID) bool {
	if !r.TaskBound {
		return true
	}
	return r.TaskSessionID.Valid && sessionID.Valid && r.TaskSessionID.Bytes == sessionID.Bytes
}

// ReadAccess allows the creator while no guest has written (or when the
// creator is the human current owner), and the human current owner read-only
// for owner-visible channel sources.
func (r Reader) ReadAccess(session db.ChatSession, agentOwnerID string) Access {
	if !r.OwnsTaskSession(session.ID) {
		return Denied
	}
	isOwner := r.Human && agentOwnerID != "" && agentOwnerID == r.UserID
	if util.UUIDToString(session.CreatorID) == r.UserID && (!session.HasGuestHistory || isOwner) {
		return AsCreator
	}
	if isOwner && OwnerVisibleSource(session) {
		return AsOwner
	}
	return Denied
}

// MayCancelTask lets the owner view stop a run but not rewrite queued input,
// which for a channel session is the guest's message.
func (r Reader) MayCancelTask(session db.ChatSession, agentOwnerID string, queuedOnly bool) bool {
	switch r.ReadAccess(session, agentOwnerID) {
	case AsCreator:
		return true
	case AsOwner:
		return !queuedOnly
	default:
		return false
	}
}

// ListVisible filters rows whose SQL already applied the human predicate.
func (r Reader) ListVisible(sessionID, creatorID pgtype.UUID, hasGuestHistory bool) bool {
	if r.Human {
		return true
	}
	return r.OwnsTaskSession(sessionID) && !hasGuestHistory && util.UUIDToString(creatorID) == r.UserID
}

// OwnerVisibleSource marks channel transcripts that must be archived rather
// than permanently deleted and whose owner decides access.
func OwnerVisibleSource(session db.ChatSession) bool {
	return session.SourceChannelType.Valid && channel.OwnerVisibleChatSource(session.SourceChannelType.String)
}
