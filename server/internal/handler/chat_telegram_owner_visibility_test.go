package handler

import (
	"context"
	"net/http"
	"testing"

	"github.com/multica-ai/multica/server/internal/middleware"
	"github.com/multica-ai/multica/server/internal/testutil"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type telegramOwnerVisibilityFixture struct {
	agentID           string
	creatorID         string
	secondSenderID    string
	adminID           string
	peerID            string
	privateSessionID  string
	groupSessionID    string
	archivedSessionID string
	privateMessageID  string
}

func newTelegramOwnerVisibilityFixture(t *testing.T) telegramOwnerVisibilityFixture {
	t.Helper()

	creatorID := dbfx.User(t, "Telegram transcript creator", "telegram-transcript-creator@multica.test")
	secondSenderID := dbfx.User(t, "Telegram second sender", "telegram-second-sender@multica.test")
	adminID := dbfx.User(t, "Telegram non-owner admin", "telegram-non-owner-admin@multica.test")
	peerID := dbfx.User(t, "Telegram workspace peer", "telegram-workspace-peer@multica.test")
	for userID, role := range map[string]string{
		creatorID:      "member",
		secondSenderID: "member",
		adminID:        "admin",
		peerID:         "member",
	} {
		dbfx.Member(t, testWorkspaceID, userID, role)
	}

	agentID := dbfx.Agent(t, "Telegram owner-visible agent", handlerTestRuntimeID(t), testutil.Cols{
		"visibility":      "workspace",
		"permission_mode": "public_to",
		"owner_id":        testUserID,
	})
	dbfx.Insert(t, "agent_invocation_target", testutil.Cols{
		"agent_id":    agentID,
		"target_type": "workspace",
		"target_id":   testWorkspaceID,
	})

	newSession := func(title, creatorID, chatType, status string) string {
		t.Helper()
		return dbfx.ChatSession(t, agentID, testutil.Cols{
			"creator_id":                   creatorID,
			"title":                        title,
			"status":                       status,
			"zbs_source_channel_type":      "telegram",
			"zbs_source_channel_chat_type": chatType,
			"explicitly_created_at":        testutil.Raw("now()"),
		})
	}

	privateSessionID := newSession("Telegram direct audit", creatorID, "p2p", "active")
	privateMessageID := dbfx.Insert(t, "chat_message", testutil.Cols{
		"chat_session_id":         privateSessionID,
		"role":                    "user",
		"content":                 "private Telegram message",
		"zbs_sender_user_id":      creatorID,
		"zbs_sender_external_id":  "tg-creator-1001",
		"zbs_sender_display_name": "Telegram Creator",
		"channel_ingested":        true,
	})

	groupSessionID := newSession("Telegram group audit", creatorID, "group", "active")
	for _, message := range []struct {
		content, userID, externalID, displayName string
	}{
		{"first group message", creatorID, "tg-creator-1001", "Telegram Creator"},
		{"second group message", secondSenderID, "tg-sender-2002", "Second Telegram Sender"},
	} {
		dbfx.Insert(t, "chat_message", testutil.Cols{
			"chat_session_id":         groupSessionID,
			"role":                    "user",
			"content":                 message.content,
			"zbs_sender_user_id":      message.userID,
			"zbs_sender_external_id":  message.externalID,
			"zbs_sender_display_name": message.displayName,
			"channel_ingested":        true,
		})
	}

	archivedSessionID := newSession("Archived Telegram audit", creatorID, "group", "archived")
	dbfx.Insert(t, "chat_message", testutil.Cols{
		"chat_session_id":    archivedSessionID,
		"role":               "user",
		"content":            "retained archived message",
		"zbs_sender_user_id": creatorID,
		"channel_ingested":   true,
	})

	return telegramOwnerVisibilityFixture{
		agentID:           agentID,
		creatorID:         creatorID,
		secondSenderID:    secondSenderID,
		adminID:           adminID,
		peerID:            peerID,
		privateSessionID:  privateSessionID,
		groupSessionID:    groupSessionID,
		archivedSessionID: archivedSessionID,
		privateMessageID:  privateMessageID,
	}
}

func telegramVisibilityRequest(t *testing.T, userID, workspaceID, method, path string, body any, params ...string) *http.Request {
	t.Helper()
	req := testutil.WithHeaders(testutil.JSONRequest(method, path, body),
		"X-User-ID", userID,
		"X-Workspace-ID", workspaceID,
	)
	if len(params) > 0 {
		req = testutil.WithURLParams(req, params...)
	}
	member, err := testHandler.Queries.GetMemberByUserAndWorkspace(context.Background(), db.GetMemberByUserAndWorkspaceParams{
		UserID:      parseUUID(userID),
		WorkspaceID: parseUUID(workspaceID),
	})
	if err != nil {
		t.Fatalf("load request member: %v", err)
	}
	return req.WithContext(middleware.SetMemberContext(req.Context(), workspaceID, member))
}

func findChatSessionResponse(rows []ChatSessionResponse, id string) (ChatSessionResponse, bool) {
	for _, row := range rows {
		if row.ID == id {
			return row, true
		}
	}
	return ChatSessionResponse{}, false
}

func TestTelegramOwnerVisibility_ListReadAndSenderAttribution(t *testing.T) {
	fx := newTelegramOwnerVisibilityFixture(t)

	ownerListReq := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions?status=all", nil)
	var ownerRows []ChatSessionResponse
	testutil.Call(t, testHandler.ListChatSessions, ownerListReq).Want(http.StatusOK).JSON(&ownerRows)
	for _, sessionID := range []string{fx.privateSessionID, fx.groupSessionID, fx.archivedSessionID} {
		row, ok := findChatSessionResponse(ownerRows, sessionID)
		if !ok {
			t.Fatalf("agent owner list omitted Telegram session %s", sessionID)
		}
		if !row.ReadOnly || row.AccessMode != "viewer" || row.SourceChannelType != "telegram" {
			t.Fatalf("owner row %s = %+v, want Telegram viewer row", sessionID, row)
		}
		if row.HasUnread || row.UnreadCount != 0 {
			t.Fatalf("owner row %s consumed creator unread state: %+v", sessionID, row)
		}
	}

	activeReq := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions", nil)
	var activeRows []ChatSessionResponse
	testutil.Call(t, testHandler.ListChatSessions, activeReq).Want(http.StatusOK).JSON(&activeRows)
	if _, ok := findChatSessionResponse(activeRows, fx.archivedSessionID); ok {
		t.Fatal("active list exposed archived Telegram session")
	}

	getReq := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.privateSessionID, nil, "sessionId", fx.privateSessionID)
	var ownerSession ChatSessionResponse
	testutil.Call(t, testHandler.GetChatSession, getReq).Want(http.StatusOK).JSON(&ownerSession)
	if !ownerSession.ReadOnly || ownerSession.AccessMode != "viewer" {
		t.Fatalf("owner single-session response = %+v", ownerSession)
	}

	creatorReq := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.privateSessionID, nil, "sessionId", fx.privateSessionID)
	var creatorSession ChatSessionResponse
	testutil.Call(t, testHandler.GetChatSession, creatorReq).Want(http.StatusOK).JSON(&creatorSession)
	if creatorSession.ReadOnly || creatorSession.AccessMode != "owner" {
		t.Fatalf("creator lost full access: %+v", creatorSession)
	}

	messagesReq := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.groupSessionID+"/messages", nil, "sessionId", fx.groupSessionID)
	var messages []ChatMessageResponse
	testutil.Call(t, testHandler.ListChatMessages, messagesReq).Want(http.StatusOK).JSON(&messages)
	if len(messages) != 2 {
		t.Fatalf("group messages = %d, want 2", len(messages))
	}
	wantSenders := map[string]struct {
		userID, externalID, displayName string
	}{
		"first group message":  {fx.creatorID, "tg-creator-1001", "Telegram Creator"},
		"second group message": {fx.secondSenderID, "tg-sender-2002", "Second Telegram Sender"},
	}
	for _, message := range messages {
		want, ok := wantSenders[message.Content]
		if !ok || message.SenderUserID == nil || *message.SenderUserID != want.userID ||
			message.SenderExternalID == nil || *message.SenderExternalID != want.externalID ||
			message.SenderDisplayName == nil || *message.SenderDisplayName != want.displayName {
			t.Fatalf("sender attribution for %q = %+v, want %+v", message.Content, message, want)
		}
	}

	for _, userID := range []string{fx.adminID, fx.peerID} {
		peerGet := telegramVisibilityRequest(t, userID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.privateSessionID, nil, "sessionId", fx.privateSessionID)
		testutil.Call(t, testHandler.GetChatSession, peerGet).Want(http.StatusForbidden)

		peerList := telegramVisibilityRequest(t, userID, testWorkspaceID, http.MethodGet, "/api/chat/sessions?status=all", nil)
		var peerRows []ChatSessionResponse
		testutil.Call(t, testHandler.ListChatSessions, peerList).Want(http.StatusOK).JSON(&peerRows)
		if _, ok := findChatSessionResponse(peerRows, fx.privateSessionID); ok {
			t.Fatalf("non-owner %s saw shared Telegram transcript", userID)
		}
	}

	ownerOwnSessionID := dbfx.ChatSession(t, fx.agentID, testutil.Cols{
		"creator_id":                   testUserID,
		"title":                        "Owner-created Telegram session",
		"zbs_source_channel_type":      "telegram",
		"zbs_source_channel_chat_type": "p2p",
		"explicitly_created_at":        testutil.Raw("now()"),
	})
	ownerListReq = telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions?status=all", nil)
	testutil.Call(t, testHandler.ListChatSessions, ownerListReq).Want(http.StatusOK).JSON(&ownerRows)
	count := 0
	for _, row := range ownerRows {
		if row.ID == ownerOwnSessionID {
			count++
			if row.ReadOnly || row.AccessMode != "owner" {
				t.Fatalf("owner-created row became viewer: %+v", row)
			}
		}
	}
	if count != 1 {
		t.Fatalf("owner-created Telegram session appeared %d times, want once", count)
	}
}

func TestTelegramOwnerVisibility_ReadOnlyWriteBoundary(t *testing.T) {
	fx := newTelegramOwnerVisibilityFixture(t)
	validID := fx.privateMessageID
	taskID := dbfx.Task(t, fx.agentID, testutil.Cols{
		"chat_session_id": fx.privateSessionID,
		"runtime_id":      handlerTestRuntimeID(t),
	})

	tests := []struct {
		name, method, path string
		body               any
		run                http.HandlerFunc
		params             []string
	}{
		{"rename", http.MethodPatch, "/api/chat/sessions/" + fx.privateSessionID, map[string]any{"title": "hidden rename"}, testHandler.UpdateChatSession, []string{"sessionId", fx.privateSessionID}},
		{"pin", http.MethodPatch, "/api/chat/sessions/" + fx.privateSessionID + "/pin", map[string]any{"pinned": true}, testHandler.SetChatSessionPinned, []string{"sessionId", fx.privateSessionID}},
		{"archive", http.MethodPatch, "/api/chat/sessions/" + fx.privateSessionID + "/archive", map[string]any{"archived": true}, testHandler.SetChatSessionArchived, []string{"sessionId", fx.privateSessionID}},
		{"delete", http.MethodDelete, "/api/chat/sessions/" + fx.privateSessionID, nil, testHandler.DeleteChatSession, []string{"sessionId", fx.privateSessionID}},
		{"send", http.MethodPost, "/api/chat/sessions/" + fx.privateSessionID + "/messages", map[string]any{"content": "must not send"}, testHandler.SendChatMessage, []string{"sessionId", fx.privateSessionID}},
		{"regenerate quick actions", http.MethodPost, "/api/chat/sessions/" + fx.privateSessionID + "/quick-actions/regenerate", nil, testHandler.RegenerateChatQuickActions, []string{"sessionId", fx.privateSessionID}},
		{"mark read", http.MethodPost, "/api/chat/sessions/" + fx.privateSessionID + "/read", nil, testHandler.MarkChatSessionRead, []string{"sessionId", fx.privateSessionID}},
		{"list draft restores", http.MethodGet, "/api/chat/sessions/" + fx.privateSessionID + "/draft-restores", nil, testHandler.ListChatDraftRestores, []string{"sessionId", fx.privateSessionID}},
		{"consume draft restore", http.MethodDelete, "/api/chat/sessions/" + fx.privateSessionID + "/draft-restores/" + validID, nil, testHandler.ConsumeChatDraftRestore, []string{"sessionId", fx.privateSessionID, "restoreId", validID}},
		{"get pending task", http.MethodGet, "/api/chat/sessions/" + fx.privateSessionID + "/pending-task", nil, testHandler.GetPendingChatTask, []string{"sessionId", fx.privateSessionID}},
		{"prioritize queued task", http.MethodPost, "/api/chat/sessions/" + fx.privateSessionID + "/tasks/" + taskID + "/prioritize", nil, testHandler.PrioritizeQueuedChatTask, []string{"sessionId", fx.privateSessionID, "taskId", taskID}},
		{"clear queued tasks", http.MethodDelete, "/api/chat/sessions/" + fx.privateSessionID + "/queued-tasks", nil, testHandler.ClearQueuedChatTasks, []string{"sessionId", fx.privateSessionID}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := telegramVisibilityRequest(t, testUserID, testWorkspaceID, tc.method, tc.path, tc.body, tc.params...)
			testutil.Call(t, tc.run, req).Want(http.StatusForbidden)
		})
	}

	// The read-only owner may still stop a run (for example an agent answering
	// a guest badly); it only may not rewrite the guest's input.
	t.Run("cancel running task", func(t *testing.T) {
		runningID := dbfx.Task(t, fx.agentID, testutil.Cols{
			"chat_session_id": fx.privateSessionID,
			"runtime_id":      handlerTestRuntimeID(t),
			"status":          "running",
			"dispatched_at":   testutil.Raw("now()"),
			"started_at":      testutil.Raw("now()"),
		})
		req := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodPost, "/api/tasks/"+runningID+"/cancel", nil, "taskId", runningID)
		testutil.Call(t, testHandler.CancelTaskByUser, req).Want(http.StatusOK)
	})
}

func TestTelegramOwnerVisibility_RetentionOwnershipTransferAndAttachmentACL(t *testing.T) {
	fx := newTelegramOwnerVisibilityFixture(t)
	attachmentStorage := &mockStorageNoCdn{}
	originalStorage := testHandler.Storage
	testHandler.Storage = attachmentStorage
	t.Cleanup(func() { testHandler.Storage = originalStorage })

	installationID := dbfx.Insert(t, "channel_installation", testutil.Cols{
		"workspace_id":      testWorkspaceID,
		"agent_id":          fx.agentID,
		"channel_type":      "telegram",
		"config":            testutil.Raw(`'{"app_id":"owner-visibility-test"}'::jsonb`),
		"status":            "active",
		"installer_user_id": fx.creatorID,
	})
	dbfx.Insert(t, "channel_chat_session_binding", testutil.Cols{
		"chat_session_id": fx.privateSessionID,
		"installation_id": installationID,
		"channel_type":    "telegram",
		"channel_chat_id": "owner-visibility-private",
		"chat_type":       "p2p",
		"config":          testutil.Raw("'{}'::jsonb"),
	})

	archiveReq := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodPatch, "/api/chat/sessions/"+fx.privateSessionID+"/archive", map[string]any{"archived": true}, "sessionId", fx.privateSessionID)
	testutil.Call(t, testHandler.SetChatSessionArchived, archiveReq).Want(http.StatusOK)

	var status, source string
	dbfx.QueryRow(t, `SELECT status, zbs_source_channel_type FROM chat_session WHERE id = $1`, fx.privateSessionID).Scan(&status, &source)
	if status != "archived" || source != "telegram" {
		t.Fatalf("archived Telegram session lost durable source: status=%q source=%q", status, source)
	}
	if got := dbfx.Count(t, `SELECT count(*) FROM chat_message WHERE chat_session_id = $1`, fx.privateSessionID); got != 1 {
		t.Fatalf("archive retained %d messages, want 1", got)
	}
	if got := dbfx.Count(t, `SELECT count(*) FROM channel_chat_session_binding WHERE chat_session_id = $1`, fx.privateSessionID); got != 0 {
		t.Fatalf("archive retained %d live route bindings, want 0", got)
	}
	dbfx.Exec(t, `UPDATE channel_installation SET status = 'revoked' WHERE id = $1`, installationID)

	ownerGet := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.privateSessionID, nil, "sessionId", fx.privateSessionID)
	testutil.Call(t, testHandler.GetChatSession, ownerGet).Want(http.StatusOK)
	ownerListReq := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions?status=all", nil)
	var ownerRows []ChatSessionResponse
	testutil.Call(t, testHandler.ListChatSessions, ownerListReq).Want(http.StatusOK).JSON(&ownerRows)
	if _, ok := findChatSessionResponse(ownerRows, fx.privateSessionID); !ok {
		t.Fatal("owner list omitted archived Telegram history after installation revoke")
	}
	creatorDelete := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodDelete, "/api/chat/sessions/"+fx.privateSessionID, nil, "sessionId", fx.privateSessionID)
	testutil.Call(t, testHandler.DeleteChatSession, creatorDelete).Want(http.StatusConflict)

	nonTelegramSessionID := dbfx.ChatSession(t, fx.agentID, testutil.Cols{
		"creator_id":            fx.creatorID,
		"title":                 "ordinary deletable web chat",
		"explicitly_created_at": testutil.Raw("now()"),
	})
	webDelete := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodDelete, "/api/chat/sessions/"+nonTelegramSessionID, nil, "sessionId", nonTelegramSessionID)
	testutil.Call(t, testHandler.DeleteChatSession, webDelete).Want(http.StatusNoContent)
	if got := dbfx.Count(t, `SELECT count(*) FROM chat_session WHERE id = $1`, nonTelegramSessionID); got != 0 {
		t.Fatalf("non-Telegram delete retained %d rows", got)
	}

	attachmentKey := "workspaces/" + testWorkspaceID + "/telegram/audit/telegram-audit.txt"
	attachmentStorage.put(attachmentKey, []byte("audit body"))
	attachmentID := dbfx.Insert(t, "attachment", testutil.Cols{
		"workspace_id":    testWorkspaceID,
		"chat_session_id": fx.privateSessionID,
		"chat_message_id": fx.privateMessageID,
		"uploader_type":   "member",
		"uploader_id":     fx.creatorID,
		"filename":        "telegram-audit.txt",
		"url":             "http://rustfs:9000/test-bucket/" + attachmentKey,
		"content_type":    "text/plain",
		"size_bytes":      10,
	})
	for _, tc := range []struct {
		name, userID string
		want         int
	}{
		{"creator", fx.creatorID, http.StatusOK},
		{"agent owner", testUserID, http.StatusOK},
		{"workspace peer", fx.peerID, http.StatusNotFound},
		{"non-owner admin", fx.adminID, http.StatusNotFound},
	} {
		t.Run("attachment "+tc.name, func(t *testing.T) {
			req := telegramVisibilityRequest(t, tc.userID, testWorkspaceID, http.MethodGet, "/api/attachments/"+attachmentID, nil, "id", attachmentID)
			testutil.Call(t, testHandler.GetAttachmentByID, req).Want(tc.want)
		})
	}
	deleteAttachmentReq := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodDelete, "/api/attachments/"+attachmentID, nil, "id", attachmentID)
	testutil.Call(t, testHandler.DeleteAttachment, deleteAttachmentReq).Want(http.StatusConflict)
	if got := dbfx.Count(t, `SELECT count(*) FROM attachment WHERE id = $1`, attachmentID); got != 1 {
		t.Fatalf("Telegram attachment delete retained %d rows, want 1", got)
	}

	// Attachment reads must use the same agent-access boundary as transcript
	// reads. Knowing an attachment ID is not a way around revoked access.
	dbfx.Exec(t, `UPDATE agent SET permission_mode = 'private' WHERE id = $1`, fx.agentID)
	for _, tc := range []struct {
		name, path string
		run        http.HandlerFunc
	}{
		{"metadata", "/api/attachments/" + attachmentID, testHandler.GetAttachmentByID},
		{"download", "/api/attachments/" + attachmentID + "/download", testHandler.DownloadAttachment},
		{"content", "/api/attachments/" + attachmentID + "/content", testHandler.GetAttachmentContent},
	} {
		t.Run("revoked creator cannot read "+tc.name, func(t *testing.T) {
			req := telegramVisibilityRequest(t, fx.creatorID, testWorkspaceID, http.MethodGet, tc.path, nil, "id", attachmentID)
			testutil.Call(t, tc.run, req).Want(http.StatusNotFound)
		})
		t.Run("agent owner can read "+tc.name, func(t *testing.T) {
			req := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, tc.path, nil, "id", attachmentID)
			testutil.Call(t, tc.run, req).Want(http.StatusOK)
		})
	}
	dbfx.Exec(t, `UPDATE agent SET permission_mode = 'public_to' WHERE id = $1`, fx.agentID)

	dbfx.Exec(t, `UPDATE agent SET owner_id = $1 WHERE id = $2`, fx.adminID, fx.agentID)
	oldOwnerGet := telegramVisibilityRequest(t, testUserID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.groupSessionID, nil, "sessionId", fx.groupSessionID)
	testutil.Call(t, testHandler.GetChatSession, oldOwnerGet).Want(http.StatusForbidden)
	newOwnerGet := telegramVisibilityRequest(t, fx.adminID, testWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.groupSessionID, nil, "sessionId", fx.groupSessionID)
	var transferred ChatSessionResponse
	testutil.Call(t, testHandler.GetChatSession, newOwnerGet).Want(http.StatusOK).JSON(&transferred)
	if !transferred.ReadOnly || transferred.AccessMode != "viewer" {
		t.Fatalf("new owner transfer response = %+v", transferred)
	}

	foreignWorkspaceID := dbfx.Workspace(t, "Telegram foreign workspace", "telegram-owner-visibility-foreign")
	dbfx.Member(t, foreignWorkspaceID, testUserID, "owner")
	foreignReq := telegramVisibilityRequest(t, testUserID, foreignWorkspaceID, http.MethodGet, "/api/chat/sessions/"+fx.groupSessionID, nil, "sessionId", fx.groupSessionID)
	testutil.Call(t, testHandler.GetChatSession, foreignReq).Want(http.StatusNotFound)
	foreignAttachmentReq := telegramVisibilityRequest(t, testUserID, foreignWorkspaceID, http.MethodGet, "/api/attachments/"+attachmentID, nil, "id", attachmentID)
	testutil.Call(t, testHandler.GetAttachmentByID, foreignAttachmentReq).Want(http.StatusNotFound)
}
