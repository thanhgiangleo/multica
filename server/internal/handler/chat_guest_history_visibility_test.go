package handler

import (
	"context"
	"net/http"
	"testing"

	"github.com/multica-ai/multica/server/internal/util"

	"github.com/multica-ai/multica/server/internal/testutil"
)

// A guest-bearing private session remains visible to the current agent owner
// only, including after a later member message, archive, or grant revocation.
// Its human creator is no longer a transcript reader.
func TestGuestHistoryVisibility_OwnerOnlyForMixedArchivedPrivateSession(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("requires DB")
	}
	fx := newTelegramOwnerVisibilityFixture(t)
	guestID := dbfx.User(t, "Guest", "guest.history@channel.invalid", testutil.Cols{"zbs_is_shadow": true})
	dbfx.Insert(t, "chat_message", testutil.Cols{
		"chat_session_id": fx.privateSessionID, "role": "user", "content": "guest secret",
		"zbs_sender_user_id": guestID, "channel_ingested": true,
	})
	dbfx.Insert(t, "chat_message", testutil.Cols{
		"chat_session_id": fx.privateSessionID, "role": "user", "content": "member later",
		"zbs_sender_user_id": fx.creatorID, "channel_ingested": true,
	})
	dbfx.Exec(t, `UPDATE chat_session SET zbs_has_guest_history = true, status = 'archived' WHERE id = $1`, fx.privateSessionID)
	attachmentID := dbfx.Insert(t, "attachment", testutil.Cols{
		"workspace_id": testWorkspaceID, "chat_session_id": fx.privateSessionID,
		"uploader_type": "guest", "uploader_id": guestID, "filename": "guest.txt",
		"url": "http://rustfs:9000/test-bucket/guest.txt", "content_type": "text/plain", "size_bytes": 5,
	})

	for _, tc := range []struct {
		userID string
		listed bool
		read   int
		media  int
	}{
		{testUserID, true, http.StatusOK, http.StatusOK},
		{fx.creatorID, false, http.StatusForbidden, http.StatusNotFound},
	} {
		var rows []ChatSessionResponse
		list := telegramVisibilityRequest(t, tc.userID, testWorkspaceID, http.MethodGet, "/api/chat/sessions?status=all", nil)
		testutil.Call(t, testHandler.ListChatSessions, list).Want(http.StatusOK).JSON(&rows)
		if _, ok := findChatSessionResponse(rows, fx.privateSessionID); ok != tc.listed {
			t.Fatalf("user %s listed=%v, want %v", tc.userID, ok, tc.listed)
		}
		messages := telegramVisibilityRequest(t, tc.userID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.privateSessionID+"/messages", nil, "sessionId", fx.privateSessionID)
		testutil.Call(t, testHandler.ListChatMessages, messages).Want(tc.read)
		media := telegramVisibilityRequest(t, tc.userID, testWorkspaceID, http.MethodGet, "/api/attachments/"+attachmentID, nil, "id", attachmentID)
		testutil.Call(t, testHandler.GetAttachmentByID, media).Want(tc.media)
	}
	creatorArchive := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodPatch, "/api/chat/sessions/"+fx.privateSessionID+"/archive", map[string]bool{"archived": false}, "sessionId", fx.privateSessionID)
	testutil.Call(t, testHandler.SetChatSessionArchived, creatorArchive).Want(http.StatusForbidden)
}

// Group sessions keep their existing readers (the installer who created the
// route, plus the agent owner read-only) after a guest posts: the guest-history
// fence applies to private sessions only.
func TestGuestHistoryFence_GroupKeepsInstallerAccess(t *testing.T) {
	if testHandler == nil || testPool == nil {
		t.Skip("requires DB")
	}
	fx := newTelegramOwnerVisibilityFixture(t)
	ctx := context.Background()
	for _, id := range []string{fx.groupSessionID, fx.privateSessionID} {
		if err := testHandler.Queries.MarkChatSessionGuestHistory(ctx, util.MustParseUUID(id)); err != nil {
			t.Fatalf("mark guest history %s: %v", id, err)
		}
	}
	for _, tc := range []struct {
		sessionID string
		want      bool
	}{
		{fx.groupSessionID, false},
		{fx.privateSessionID, true},
	} {
		var flagged bool
		dbfx.QueryRow(t, `SELECT zbs_has_guest_history FROM chat_session WHERE id = $1`, tc.sessionID).Scan(&flagged)
		if flagged != tc.want {
			t.Fatalf("session %s zbs_has_guest_history = %v, want %v", tc.sessionID, flagged, tc.want)
		}
	}

	var rows []ChatSessionResponse
	list := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodGet, "/api/chat/sessions?status=all", nil)
	testutil.Call(t, testHandler.ListChatSessions, list).Want(http.StatusOK).JSON(&rows)
	if _, ok := findChatSessionResponse(rows, fx.groupSessionID); !ok {
		t.Fatal("installer lost the group session from their list after a guest posted")
	}
	messages := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.groupSessionID+"/messages", nil, "sessionId", fx.groupSessionID)
	testutil.Call(t, testHandler.ListChatMessages, messages).Want(http.StatusOK)
}
