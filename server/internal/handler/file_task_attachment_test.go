package handler

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func attTestUUID(b byte) pgtype.UUID {
	var u pgtype.UUID
	u.Bytes[15] = b
	u.Valid = true
	return u
}

// Canonical matrix for the task-bound attachment window; the SQL side of the
// window (IsAttachmentInChannelContext) mirrors ListChatMessagesPageForChannelContext.
func TestTaskAttachmentReadDecision(t *testing.T) {
	session, otherSession := attTestUUID(1), attTestUUID(2)
	taskID, otherTask := attTestUUID(10), attTestUUID(11)
	rev := pgtype.Int8{Int64: 3, Valid: true}

	never := func(int64) (bool, error) {
		t.Helper()
		t.Fatal("context lookup must not run")
		return false, nil
	}
	answer := func(ok bool, err error) func(int64) (bool, error) {
		return func(got int64) (bool, error) {
			if got != 3 {
				t.Fatalf("lookup revision = %d, want 3", got)
			}
			return ok, err
		}
	}

	cases := []struct {
		name      string
		task      db.AgentTaskQueue
		att       db.Attachment
		inContext func(int64) (bool, error)
		want      bool
	}{
		{"other session denied", db.AgentTaskQueue{ID: taskID, ChatSessionID: session, ChannelContextRevision: rev},
			db.Attachment{ChatSessionID: otherSession}, never, false},
		{"non-chat task denied", db.AgentTaskQueue{ID: taskID},
			db.Attachment{ChatSessionID: session}, never, false},
		{"own upload always readable", db.AgentTaskQueue{ID: taskID, ChatSessionID: session, ChannelContextRevision: rev},
			db.Attachment{ChatSessionID: session, TaskID: taskID}, never, true},
		{"no generation reads whole session", db.AgentTaskQueue{ID: taskID, ChatSessionID: session},
			db.Attachment{ChatSessionID: session, TaskID: otherTask}, never, true},
		{"channel task inside window", db.AgentTaskQueue{ID: taskID, ChatSessionID: session, ChannelContextRevision: rev},
			db.Attachment{ChatSessionID: session}, answer(true, nil), true},
		{"channel task outside window", db.AgentTaskQueue{ID: taskID, ChatSessionID: session, ChannelContextRevision: rev},
			db.Attachment{ChatSessionID: session, TaskID: otherTask}, answer(false, nil), false},
		{"lookup error fails closed", db.AgentTaskQueue{ID: taskID, ChatSessionID: session, ChannelContextRevision: rev},
			db.Attachment{ChatSessionID: session}, answer(true, errors.New("db down")), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := taskAttachmentReadDecision(tc.task, tc.att, tc.inContext); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}
