package chatpolicy

import (
	"context"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// AgentLoader loads the agent whose current owner may read owner-visible
// channel sessions.
type AgentLoader interface {
	GetAgent(ctx context.Context, id pgtype.UUID) (db.Agent, error)
}

// WebSocketReadAccess is the WebSocket scope read rule: the creator while the
// session has no guest history, or the current agent owner of an
// owner-visible source. Unlike Reader.ReadAccess it has no actor context, so
// it cannot tell human, machine and task-bound credentials apart. The agent
// lookup error is returned unchanged.
func WebSocketReadAccess(ctx context.Context, q AgentLoader, sess db.ChatSession, workspaceID pgtype.UUID, userID string) (bool, error) {
	if sess.IsProjectChannel || sess.WorkspaceID != workspaceID {
		return false, nil
	}
	uidUUID, err := util.ParseUUID(userID)
	if err != nil {
		return false, nil
	}
	if sess.CreatorID == uidUUID && !sess.HasGuestHistory {
		return true, nil
	}
	if !OwnerVisibleSource(sess) {
		return false, nil
	}
	agent, err := q.GetAgent(ctx, sess.AgentID)
	if err != nil {
		return false, err
	}
	return agent.OwnerID.Valid && agent.OwnerID == uidUUID, nil
}

// EventAudienceCandidates lists who may receive a session's realtime frames
// before the workspace-membership filter: the creator while the session has
// no guest history, plus the current agent owner of an owner-visible source.
// The agent lookup error is returned unchanged.
func EventAudienceCandidates(ctx context.Context, q AgentLoader, session db.ChatSession) ([]string, error) {
	if session.IsProjectChannel {
		return nil, nil
	}
	userIDs := []string{}
	if !session.HasGuestHistory {
		userIDs = append(userIDs, util.UUIDToString(session.CreatorID))
	}
	if !OwnerVisibleSource(session) {
		return userIDs, nil
	}
	agent, err := q.GetAgent(ctx, session.AgentID)
	if err != nil {
		return nil, err
	}
	ownerID := util.UUIDToString(agent.OwnerID)
	if ownerID != "" && (len(userIDs) == 0 || ownerID != userIDs[0]) {
		userIDs = append(userIDs, ownerID)
	}
	return userIDs, nil
}
