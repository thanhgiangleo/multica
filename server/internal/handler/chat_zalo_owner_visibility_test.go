package handler

import (
	"net/http"
	"testing"

	"github.com/multica-ai/multica/server/internal/testutil"
)

// The Telegram fixture also builds realistic sender provenance and a separate
// workspace peer. Only the durable channel source changes for this policy test.
func TestZaloOwnerVisibility_ReadOnlyAndRetention(t *testing.T) {
	fx := newTelegramOwnerVisibilityFixture(t)
	for _, sessionID := range []string{fx.privateSessionID, fx.groupSessionID, fx.archivedSessionID} {
		dbfx.Exec(t, `UPDATE chat_session SET zbs_source_channel_type = 'zalo' WHERE id = $1`, sessionID)
	}

	ownerList := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions?status=all", nil)
	var rows []ChatSessionResponse
	testutil.Call(t, testHandler.ListChatSessions, ownerList).Want(http.StatusOK).JSON(&rows)
	for _, sessionID := range []string{fx.privateSessionID, fx.groupSessionID, fx.archivedSessionID} {
		row, ok := findChatSessionResponse(rows, sessionID)
		if !ok || !row.ReadOnly || row.AccessMode != "viewer" || row.SourceChannelType != "zalo" {
			t.Fatalf("owner-visible Zalo row %s = %+v, found=%v", sessionID, row, ok)
		}
	}

	ownerGet := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.privateSessionID, nil, "sessionId", fx.privateSessionID)
	testutil.Call(t, testHandler.GetChatSession, ownerGet).Want(http.StatusOK)
	peerGet := telegramVisibilityRequest(t, fx.peerID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.privateSessionID, nil, "sessionId", fx.privateSessionID)
	testutil.Call(t, testHandler.GetChatSession, peerGet).Want(http.StatusForbidden)
	ownerDelete := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodDelete, "/api/chat/sessions/"+fx.privateSessionID, nil, "sessionId", fx.privateSessionID)
	testutil.Call(t, testHandler.DeleteChatSession, ownerDelete).Want(http.StatusForbidden)
	creatorDelete := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodDelete, "/api/chat/sessions/"+fx.privateSessionID, nil, "sessionId", fx.privateSessionID)
	testutil.Call(t, testHandler.DeleteChatSession, creatorDelete).Want(http.StatusConflict)

	attachmentID := dbfx.Insert(t, "attachment", testutil.Cols{
		"workspace_id":    testWorkspaceID,
		"chat_session_id": fx.privateSessionID,
		"chat_message_id": fx.privateMessageID,
		"uploader_type":   "member",
		"uploader_id":     fx.creatorID,
		"filename":        "channel-audit.txt",
		"url":             "http://rustfs:9000/test-bucket/channel-audit.txt",
		"content_type":    "text/plain",
		"size_bytes":      10,
	})
	for _, tc := range []struct {
		userID string
		want   int
	}{
		{testUserID, http.StatusOK},
		{fx.peerID, http.StatusNotFound},
	} {
		req := telegramVisibilityRequest(t, tc.userID, testWorkspaceID, http.MethodGet, "/api/attachments/"+attachmentID, nil, "id", attachmentID)
		testutil.Call(t, testHandler.GetAttachmentByID, req).Want(tc.want)
	}
	creatorAttachmentDelete := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodDelete, "/api/attachments/"+attachmentID, nil, "id", attachmentID)
	testutil.Call(t, testHandler.DeleteAttachment, creatorAttachmentDelete).Want(http.StatusConflict)
}
