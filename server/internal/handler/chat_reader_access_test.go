package handler

import (
	"net/http/httptest"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/zbs/chatpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func chatReaderTestUUID(b byte) pgtype.UUID {
	var id pgtype.UUID
	id.Bytes[0] = b
	id.Bytes[15] = b
	id.Valid = true
	return id
}

// The reader predicate is the canonical layer for chat transcript access; the
// handler gates (gateChatSessionForReader, canReadChatAttachment,
// ListChatSessions, pending chat tasks) delegate to it.
func TestChatSessionReadAccess(t *testing.T) {
	owner := chatReaderTestUUID(1)
	creator := chatReaderTestUUID(2)
	ownSession := chatReaderTestUUID(10)
	otherSession := chatReaderTestUUID(11)
	ownerID := uuidToString(owner)
	creatorID := uuidToString(creator)
	telegram := pgtype.Text{String: "telegram", Valid: true}

	session := func(id, creatorUUID pgtype.UUID, source pgtype.Text, guest bool) db.ChatSession {
		return db.ChatSession{ID: id, CreatorID: creatorUUID, SourceChannelType: source, HasGuestHistory: guest}
	}
	human := func(userID string) chatReader { return chatReader{UserID: userID, Human: true} }
	agentRun := func(userID string, taskSession pgtype.UUID) chatReader {
		return chatReader{UserID: userID, TaskBound: true, TaskSessionID: taskSession}
	}
	cloudNode := func(userID string) chatReader { return chatReader{UserID: userID} }

	cases := []struct {
		name    string
		reader  chatReader
		session db.ChatSession
		want    chatpolicy.Access
	}{
		{"human creator, web chat", human(creatorID), session(ownSession, creator, pgtype.Text{}, false), chatpolicy.AsCreator},
		{"human non-creator, web chat", human(ownerID), session(ownSession, creator, pgtype.Text{}, false), chatpolicy.Denied},
		{"human owner reads telegram session read-only", human(ownerID), session(ownSession, creator, telegram, false), chatpolicy.AsOwner},
		{"human owner reads guest-history session", human(ownerID), session(ownSession, creator, telegram, true), chatpolicy.AsOwner},
		{"human creator excluded after guest history", human(creatorID), session(ownSession, creator, telegram, true), chatpolicy.Denied},
		{"human creator who owns agent keeps guest-history access", human(ownerID), session(ownSession, owner, telegram, true), chatpolicy.AsCreator},
		{"human owner not granted non-channel session", human(ownerID), session(ownSession, creator, pgtype.Text{String: "slack", Valid: true}, false), chatpolicy.Denied},

		{"agent run reads own non-guest session as creator", agentRun(ownerID, ownSession), session(ownSession, owner, pgtype.Text{}, false), chatpolicy.AsCreator},
		{"agent run denied other session it created", agentRun(ownerID, ownSession), session(otherSession, owner, pgtype.Text{}, false), chatpolicy.Denied},
		{"agent run denied other owner-visible session", agentRun(ownerID, ownSession), session(otherSession, creator, telegram, false), chatpolicy.Denied},
		{"agent run denied other guest session", agentRun(ownerID, ownSession), session(otherSession, creator, telegram, true), chatpolicy.Denied},
		{"agent run never takes owner-visible branch on own session", agentRun(ownerID, ownSession), session(ownSession, creator, telegram, false), chatpolicy.Denied},
		{"agent run denied guest-history transcript even on own session", agentRun(ownerID, ownSession), session(ownSession, owner, telegram, true), chatpolicy.Denied},
		{"agent run of issue task denied every session", agentRun(ownerID, pgtype.UUID{}), session(ownSession, owner, pgtype.Text{}, false), chatpolicy.Denied},

		{"cloud node keeps plain creator access", cloudNode(ownerID), session(ownSession, owner, pgtype.Text{}, false), chatpolicy.AsCreator},
		{"cloud node denied owner-visible branch", cloudNode(ownerID), session(ownSession, creator, telegram, false), chatpolicy.Denied},
		{"cloud node denied guest-history session", cloudNode(ownerID), session(ownSession, owner, telegram, true), chatpolicy.Denied},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.reader.ReadAccess(tc.session, ownerID); got != tc.want {
				t.Fatalf("chatSessionReadAccess = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestChatSessionListVisible(t *testing.T) {
	owner := chatReaderTestUUID(1)
	creator := chatReaderTestUUID(2)
	ownSession := chatReaderTestUUID(10)
	otherSession := chatReaderTestUUID(11)
	ownerID := uuidToString(owner)

	humanOwner := chatReader{UserID: ownerID, Human: true}
	agentRun := chatReader{UserID: ownerID, TaskBound: true, TaskSessionID: ownSession}

	if !humanOwner.ListVisible(otherSession, creator, true) {
		t.Fatal("human rows are already filtered by SQL and must pass through")
	}
	if !agentRun.ListVisible(ownSession, owner, false) {
		t.Fatal("agent run must still list its own non-guest session")
	}
	if agentRun.ListVisible(otherSession, owner, false) {
		t.Fatal("agent run listed a session outside its task")
	}
	if agentRun.ListVisible(ownSession, creator, false) {
		t.Fatal("agent run listed an owner-visible row it did not create")
	}
	if agentRun.ListVisible(ownSession, owner, true) {
		t.Fatal("agent run listed a guest-history session")
	}
}

// Non-task-token requests classify without touching the database; client
// X-Agent-ID / X-Task-ID headers alone never make a request task-bound (the
// auth middleware strips them, and only its X-Actor-Source stamp counts).
func TestChatReaderFromRequestWithoutTaskToken(t *testing.T) {
	h := &Handler{}

	r := httptest.NewRequest("GET", "/api/chat/sessions", nil)
	r.Header.Set("X-Agent-ID", "00000000-0000-0000-0000-000000000001")
	r.Header.Set("X-Task-ID", "00000000-0000-0000-0000-000000000002")
	reader, err := h.chatReaderFromRequest(r, "user-1")
	if err != nil {
		t.Fatalf("member request: %v", err)
	}
	if !reader.Human || reader.TaskBound {
		t.Fatalf("member request reader = %+v, want human and not task-bound", reader)
	}

	cloud := httptest.NewRequest("GET", "/api/chat/sessions", nil)
	cloud.Header.Set("X-Actor-Source", "cloud_pat")
	reader, err = h.chatReaderFromRequest(cloud, "user-1")
	if err != nil {
		t.Fatalf("cloud request: %v", err)
	}
	if reader.Human || reader.TaskBound {
		t.Fatalf("cloud request reader = %+v, want machine and not task-bound", reader)
	}

	// A task-token stamp with an unusable task id must fail closed before any
	// lookup.
	bad := httptest.NewRequest("GET", "/api/chat/sessions", nil)
	bad.Header.Set("X-Actor-Source", "task_token")
	bad.Header.Set("X-Task-ID", "not-a-uuid")
	if _, err := h.chatReaderFromRequest(bad, "user-1"); err == nil {
		t.Fatal("task-token request with invalid task id must error")
	}
}
