package chatpolicy

import (
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func id(b byte) pgtype.UUID { return pgtype.UUID{Bytes: [16]byte{b}, Valid: true} }

func TestReadAccess(t *testing.T) {
	owner, creator := id(1), id(2)
	ownSession, otherSession := id(3), id(4)
	ownerID, creatorID := "01000000-0000-0000-0000-000000000000", "02000000-0000-0000-0000-000000000000"
	tg := pgtype.Text{String: "telegram", Valid: true}
	session := func(sid, by pgtype.UUID, src pgtype.Text, guest bool) db.ChatSession {
		return db.ChatSession{ID: sid, CreatorID: by, SourceChannelType: src, HasGuestHistory: guest}
	}
	cases := []struct {
		name   string
		reader Reader
		s      db.ChatSession
		want   Access
	}{
		{"creator", Reader{UserID: creatorID, Human: true}, session(ownSession, creator, pgtype.Text{}, false), AsCreator},
		{"guest history excludes creator", Reader{UserID: creatorID, Human: true}, session(ownSession, creator, tg, true), Denied},
		{"human owner", Reader{UserID: ownerID, Human: true}, session(ownSession, creator, tg, true), AsOwner},
		{"machine owner", Reader{UserID: ownerID}, session(ownSession, creator, tg, false), Denied},
		{"task other session", Reader{UserID: ownerID, TaskBound: true, TaskSessionID: ownSession}, session(otherSession, owner, pgtype.Text{}, false), Denied},
		{"task own session", Reader{UserID: ownerID, TaskBound: true, TaskSessionID: ownSession}, session(ownSession, owner, pgtype.Text{}, false), AsCreator},
		{"non owner-visible source", Reader{UserID: ownerID, Human: true}, session(ownSession, creator, pgtype.Text{String: "slack", Valid: true}, false), Denied},
	}
	for _, tc := range cases {
		if got := tc.reader.ReadAccess(tc.s, ownerID); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
	if (Reader{UserID: ownerID, Human: true}).MayCancelTask(session(ownSession, creator, tg, false), ownerID, true) {
		t.Fatal("owner view may not rewrite queued guest input")
	}
	if !OwnerVisibleSource(session(ownSession, creator, tg, false)) || OwnerVisibleSource(session(ownSession, creator, pgtype.Text{}, false)) {
		t.Fatal("OwnerVisibleSource mismatch")
	}
}
