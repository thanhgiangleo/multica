package main

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/zbs/chatpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type chatEventAudience struct {
	WorkspaceID string
	UserIDs     []string
}

type chatEventAudienceResolver interface {
	ResolveChatEventAudience(context.Context, string) (chatEventAudience, error)
}

type chatAudienceQuerier interface {
	GetChatSession(context.Context, pgtype.UUID) (db.ChatSession, error)
	GetAgent(context.Context, pgtype.UUID) (db.Agent, error)
	GetMemberByUserAndWorkspace(context.Context, db.GetMemberByUserAndWorkspaceParams) (db.Member, error)
}

type dbChatEventAudienceResolver struct{ q chatAudienceQuerier }

// ResolveChatEventAudience returns who may receive a chat session's realtime
// frames: the creator (while the session has no guest history) plus, for
// owner-visible channel sources, the current agent owner. Every candidate must
// still be a member of the session's workspace — a creator or agent owner who
// left the workspace keeps no realtime view of it. Any lookup error fails the
// whole resolution so the caller drops the frame.
//
// A session deleted by the request that published the event has no row left.
// DeleteChatSession pins the audience it computed from the row before deleting
// it (handler.PinnedChatEventAudience); that pin is the only way a missing row
// resolves, so an unknown session still fails closed.
func (r dbChatEventAudienceResolver) ResolveChatEventAudience(ctx context.Context, sessionID string) (chatEventAudience, error) {
	id, err := util.ParseUUID(sessionID)
	if err != nil {
		return chatEventAudience{}, err
	}
	candidates, err := r.candidates(ctx, id, sessionID)
	if err != nil {
		return chatEventAudience{}, err
	}
	workspaceUUID, err := util.ParseUUID(candidates.WorkspaceID)
	if err != nil {
		return chatEventAudience{}, err
	}
	audience := chatEventAudience{WorkspaceID: candidates.WorkspaceID, UserIDs: []string{}}
	for _, userID := range candidates.UserIDs {
		userUUID, err := util.ParseUUID(userID)
		if err != nil {
			continue
		}
		if _, err := r.q.GetMemberByUserAndWorkspace(ctx, db.GetMemberByUserAndWorkspaceParams{
			UserID: userUUID, WorkspaceID: workspaceUUID,
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			return chatEventAudience{}, err
		}
		audience.UserIDs = append(audience.UserIDs, userID)
	}
	return audience, nil
}

// candidates is the audience before the workspace-membership filter.
func (r dbChatEventAudienceResolver) candidates(ctx context.Context, id pgtype.UUID, sessionID string) (chatEventAudience, error) {
	session, err := r.q.GetChatSession(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		if pinned, ok := handler.PinnedChatEventAudience(sessionID); ok {
			return chatEventAudience{WorkspaceID: pinned.WorkspaceID, UserIDs: append([]string{}, pinned.UserIDs...)}, nil
		}
	}
	if err != nil {
		return chatEventAudience{}, err
	}
	userIDs, err := chatpolicy.EventAudienceCandidates(ctx, r.q, session)
	if err != nil {
		return chatEventAudience{}, err
	}
	return chatEventAudience{WorkspaceID: util.UUIDToString(session.WorkspaceID), UserIDs: userIDs}, nil
}

// canReadChatSession is the WebSocket chat scope rule (see
// chatpolicy.WebSocketReadAccess). HTTP additionally distinguishes human and
// machine credentials at its own policy boundary.
func (a *dbScopeAuthorizer) canReadChatSession(ctx context.Context, sess db.ChatSession, wsUUID pgtype.UUID, userID string) (bool, error) {
	allowed, err := chatpolicy.WebSocketReadAccess(ctx, a.q, sess, wsUUID, userID)
	if err != nil {
		return scopeLookupErr(err)
	}
	return allowed, nil
}
