package main

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/realtime"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

// memberAudienceQuerier adds workspace membership to fakeScopeQuerier.
type memberAudienceQuerier struct {
	*fakeScopeQuerier
	members   map[[2][16]byte]bool
	memberErr error
}

func memberSet(ws pgtype.UUID, users ...pgtype.UUID) map[[2][16]byte]bool {
	out := map[[2][16]byte]bool{}
	for _, u := range users {
		out[[2][16]byte{u.Bytes, ws.Bytes}] = true
	}
	return out
}

func (m *memberAudienceQuerier) GetMemberByUserAndWorkspace(_ context.Context, arg db.GetMemberByUserAndWorkspaceParams) (db.Member, error) {
	if m.memberErr != nil {
		return db.Member{}, m.memberErr
	}
	if m.members[[2][16]byte{arg.UserID.Bytes, arg.WorkspaceID.Bytes}] {
		return db.Member{UserID: arg.UserID, WorkspaceID: arg.WorkspaceID}, nil
	}
	return db.Member{}, pgx.ErrNoRows
}

type telegramAudienceFixture struct {
	q                         *memberAudienceQuerier
	ws, creator, owner, sess  pgtype.UUID
	creatorStr, ownerStr, sID string
}

func newTelegramAudienceFixture(t *testing.T) telegramAudienceFixture {
	t.Helper()
	var f telegramAudienceFixture
	_, f.ws = mustUUID(t)
	f.creatorStr, f.creator = mustUUID(t)
	f.ownerStr, f.owner = mustUUID(t)
	f.sID, f.sess = mustUUID(t)
	_, agent := mustUUID(t)
	f.q = &memberAudienceQuerier{fakeScopeQuerier: &fakeScopeQuerier{
		sessions: map[[16]byte]db.ChatSession{f.sess.Bytes: {
			ID: f.sess, WorkspaceID: f.ws, CreatorID: f.creator, AgentID: agent, Status: "active",
			SourceChannelType: pgtype.Text{String: "telegram", Valid: true},
		}},
		agents: map[[16]byte]db.Agent{agent.Bytes: {ID: agent, OwnerID: f.owner}},
	}}
	return f
}

func TestDBChatEventAudienceDropsOwnerWhoLeftWorkspace(t *testing.T) {
	f := newTelegramAudienceFixture(t)
	f.q.members = memberSet(f.ws, f.creator) // owner is no longer a member
	audience, err := (dbChatEventAudienceResolver{q: f.q}).ResolveChatEventAudience(context.Background(), f.sID)
	if err != nil {
		t.Fatal(err)
	}
	if len(audience.UserIDs) != 1 || audience.UserIDs[0] != f.creatorStr {
		t.Fatalf("audience=%v, want only the creator %s", audience.UserIDs, f.creatorStr)
	}
}

func TestDBChatEventAudienceDropsCreatorWhoLeftWorkspace(t *testing.T) {
	f := newTelegramAudienceFixture(t)
	f.q.members = memberSet(f.ws, f.owner)
	audience, err := (dbChatEventAudienceResolver{q: f.q}).ResolveChatEventAudience(context.Background(), f.sID)
	if err != nil {
		t.Fatal(err)
	}
	if len(audience.UserIDs) != 1 || audience.UserIDs[0] != f.ownerStr {
		t.Fatalf("audience=%v, want only the owner %s", audience.UserIDs, f.ownerStr)
	}
}

func TestDBChatEventAudienceMembershipErrorFailsClosed(t *testing.T) {
	f := newTelegramAudienceFixture(t)
	f.q.memberErr = errors.New("db down")
	if _, err := (dbChatEventAudienceResolver{q: f.q}).ResolveChatEventAudience(context.Background(), f.sID); err == nil {
		t.Fatal("membership lookup error must fail the resolution")
	}
}

func TestDBChatEventAudienceMissingSessionWithoutPinFailsClosed(t *testing.T) {
	f := newTelegramAudienceFixture(t)
	f.q.members = memberSet(f.ws, f.creator, f.owner)
	missing, _ := mustUUID(t)
	if _, err := (dbChatEventAudienceResolver{q: f.q}).ResolveChatEventAudience(context.Background(), missing); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("err=%v, want ErrNoRows for an unpinned deleted session", err)
	}
}

// DeleteChatSession pins the audience it computed from the row before the
// delete; the post-commit chat:session_deleted reaches the deleter's sockets
// while task:cancelled carries only workspace-visible metadata.
func TestRegisterListeners_DeletedSessionUsesPinnedAudience(t *testing.T) {
	f := newTelegramAudienceFixture(t)
	f.q.members = memberSet(f.ws, f.creator)
	deletedStr, _ := mustUUID(t)
	wsStr := util.UUIDToString(f.ws)
	release := handler.PinChatEventAudience(deletedStr, handler.PinnedChatAudience{
		WorkspaceID: wsStr, UserIDs: []string{f.creatorStr},
	})

	bus := events.New()
	fb := &fakeBroadcaster{}
	registerListeners(bus, fb, dbChatEventAudienceResolver{q: f.q})
	bus.Publish(events.Event{
		Type: protocol.EventTaskCancelled, WorkspaceID: wsStr, ActorType: "system",
		TaskID: "task-1", ChatSessionID: deletedStr,
		Payload: map[string]any{"task_id": "task-1", "chat_session_id": deletedStr},
	})
	bus.Publish(events.Event{
		Type: protocol.EventChatSessionDeleted, WorkspaceID: wsStr, ActorType: "member", ActorID: f.creatorStr,
		ChatSessionID: deletedStr, Payload: protocol.ChatSessionDeletedPayload{ChatSessionID: deletedStr},
	})
	release()

	if len(fb.userCalls) != 0 || len(fb.workspaceCalls) != 1 || len(fb.scopeCalls) != 1 {
		t.Fatalf("deleted-session fanout: users=%+v workspace=%+v scope=%+v", fb.userCalls, fb.workspaceCalls, fb.scopeCalls)
	}
	if fb.workspaceCalls[0].workspaceID != wsStr ||
		fb.scopeCalls[0].scopeType != realtime.ScopeWorkspaceMember ||
		fb.scopeCalls[0].scopeID != realtime.WorkspaceMemberScopeID(wsStr, f.creatorStr) {
		t.Fatalf("deleted-session frame went to wrong audience: workspace=%+v scope=%+v", fb.workspaceCalls, fb.scopeCalls)
	}
	var cancelled struct {
		Payload map[string]any `json:"payload"`
	}
	if err := json.Unmarshal(fb.workspaceCalls[0].msg, &cancelled); err != nil {
		t.Fatal(err)
	}
	if len(cancelled.Payload) != 2 || cancelled.Payload["task_id"] != "task-1" || cancelled.Payload["chat_session_id"] != deletedStr {
		t.Fatalf("cancelled frame = %#v, want only task and session ID", cancelled.Payload)
	}

	// Once released, the same missing session fails closed again.
	fb2 := &fakeBroadcaster{}
	bus2 := events.New()
	registerListeners(bus2, fb2, dbChatEventAudienceResolver{q: f.q})
	bus2.Publish(events.Event{
		Type: protocol.EventChatSessionDeleted, WorkspaceID: wsStr, ActorType: "member", ActorID: f.creatorStr,
		ChatSessionID: deletedStr, Payload: protocol.ChatSessionDeletedPayload{ChatSessionID: deletedStr},
	})
	if len(fb2.scopeCalls) != 0 || len(fb2.userCalls) != 0 || len(fb2.workspaceCalls) != 0 {
		t.Fatalf("released pin still delivered: %+v %+v %+v", fb2.scopeCalls, fb2.userCalls, fb2.workspaceCalls)
	}
}
