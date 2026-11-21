package chatpolicy

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type fakeAgents struct {
	agent db.Agent
	err   error
	calls int
}

func (f *fakeAgents) GetAgent(context.Context, pgtype.UUID) (db.Agent, error) {
	f.calls++
	return f.agent, f.err
}

func session(creator pgtype.UUID, source string, guest bool) db.ChatSession {
	return db.ChatSession{
		WorkspaceID: id(1), AgentID: id(2), CreatorID: creator, HasGuestHistory: guest,
		SourceChannelType: pgtype.Text{String: source, Valid: source != ""},
	}
}

func TestWebSocketReadAccess(t *testing.T) {
	creator, owner, other := id(10), id(11), id(12)
	lookupErr := errors.New("db down")
	for _, tc := range []struct {
		name      string
		sess      db.ChatSession
		workspace pgtype.UUID
		userID    string
		agents    *fakeAgents
		want      bool
		wantErr   error
		lookups   int
	}{
		{"creator of a private chat", session(creator, "", false), id(1), util.UUIDToString(creator), &fakeAgents{}, true, nil, 0},
		{"other member of a private chat", session(creator, "", false), id(1), util.UUIDToString(other), &fakeAgents{agent: db.Agent{OwnerID: other}}, false, nil, 0},
		{"another workspace", session(creator, "", false), id(9), util.UUIDToString(creator), &fakeAgents{}, false, nil, 0},
		{"unparsable user", session(creator, "", false), id(1), "not-a-uuid", &fakeAgents{}, false, nil, 0},
		{"creator after a guest wrote", session(creator, "telegram", true), id(1), util.UUIDToString(creator), &fakeAgents{agent: db.Agent{OwnerID: owner}}, false, nil, 1},
		{"agent owner of a channel chat", session(creator, "telegram", true), id(1), util.UUIDToString(owner), &fakeAgents{agent: db.Agent{OwnerID: owner}}, true, nil, 1},
		{"owner lookup fails", session(creator, "telegram", false), id(1), util.UUIDToString(owner), &fakeAgents{err: lookupErr}, false, lookupErr, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := WebSocketReadAccess(context.Background(), tc.agents, tc.sess, tc.workspace, tc.userID)
			if got != tc.want || !errors.Is(err, tc.wantErr) || tc.agents.calls != tc.lookups {
				t.Fatalf("WebSocketReadAccess = (%v, %v) after %d lookups, want (%v, %v) after %d", got, err, tc.agents.calls, tc.want, tc.wantErr, tc.lookups)
			}
		})
	}
}

func TestEventAudienceCandidates(t *testing.T) {
	creator, owner := id(10), id(11)
	c, o := util.UUIDToString(creator), util.UUIDToString(owner)
	lookupErr := errors.New("db down")
	for _, tc := range []struct {
		name    string
		sess    db.ChatSession
		agents  *fakeAgents
		want    []string
		wantErr error
	}{
		{"private chat reaches its creator", session(creator, "", false), &fakeAgents{}, []string{c}, nil},
		{"channel chat adds the agent owner", session(creator, "telegram", false), &fakeAgents{agent: db.Agent{OwnerID: owner}}, []string{c, o}, nil},
		{"owner who created the chat is listed once", session(owner, "telegram", false), &fakeAgents{agent: db.Agent{OwnerID: owner}}, []string{o}, nil},
		{"guest history drops the creator", session(creator, "telegram", true), &fakeAgents{agent: db.Agent{OwnerID: owner}}, []string{o}, nil},
		{"agent without owner", session(creator, "telegram", true), &fakeAgents{}, []string{}, nil},
		{"owner lookup fails", session(creator, "telegram", false), &fakeAgents{err: lookupErr}, nil, lookupErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := EventAudienceCandidates(context.Background(), tc.agents, tc.sess)
			if !errors.Is(err, tc.wantErr) || (tc.wantErr == nil && !reflect.DeepEqual(got, tc.want)) {
				t.Fatalf("EventAudienceCandidates = (%v, %v), want (%v, %v)", got, err, tc.want, tc.wantErr)
			}
		})
	}
}
