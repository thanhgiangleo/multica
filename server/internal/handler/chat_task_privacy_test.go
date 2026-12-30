package handler

import (
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/middleware"
	"github.com/multica-ai/multica/server/internal/testutil"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

type chatTaskPrivacyFixture struct {
	ownerID       string
	agentID       string
	chatTaskID    string
	channelTaskID string
	issueTaskID   string
}

// Use a member's private chat, a channel task requested by another member
// and an issue task on the same agent. The second member is the workspace
// owner, so admin privileges cannot be what decides transcript access.
func seedChatTaskPrivacy(t *testing.T) chatTaskPrivacyFixture {
	t.Helper()
	ownerID := dbfx.User(t, "Chat task owner", "chat-task-privacy-owner@example.test")
	dbfx.Member(t, testWorkspaceID, ownerID, "member")
	runtimeID := handlerTestRuntimeID(t)
	agentID := dbfx.Agent(t, "chat task privacy agent", runtimeID, testutil.Cols{"owner_id": ownerID})
	chatSessionID := dbfx.ChatSession(t, agentID, testutil.Cols{"creator_id": ownerID})
	chatTaskID := dbfx.Task(t, agentID, testutil.Cols{
		"runtime_id":      runtimeID,
		"chat_session_id": chatSessionID,
		"status":          "completed",
		"completed_at":    testutil.Raw("now()"),
		"result":          testutil.Raw(`'{"output":"private chat reply"}'::jsonb`),
		"error":           "private chat error",
	})
	dbfx.Insert(t, "task_message", testutil.Cols{
		"task_id": chatTaskID,
		"seq":     1,
		"type":    "text",
		"content": "private chat transcript",
	})
	// The first caller and the author of the next turn are different people.
	channelID := dbfx.ChatSession(t, agentID, testutil.Cols{"creator_id": ownerID, "is_project_channel": true})
	channelTaskID := dbfx.Task(t, agentID, testutil.Cols{
		"runtime_id": runtimeID, "chat_session_id": channelID, "initiator_user_id": testUserID,
		"status": "running", "started_at": testutil.Raw("now()"),
		"result": testutil.Raw(`'{"output":"channel reply"}'::jsonb`),
		"error":  "channel error",
	})
	dbfx.Insert(t, "task_message", testutil.Cols{
		"task_id": channelTaskID, "seq": 1, "type": "text", "content": "channel transcript",
	})
	issueID := dbfx.Issue(t, "chat task privacy issue", testutil.Cols{"status": "in_progress"})
	issueTaskID := dbfx.Task(t, agentID, testutil.Cols{
		"runtime_id": runtimeID,
		"issue_id":   issueID,
		"status":     "running",
		"started_at": testutil.Raw("now()"),
		"result":     testutil.Raw(`'{"output":"issue output"}'::jsonb`),
		"error":      "issue error",
	})
	return chatTaskPrivacyFixture{ownerID: ownerID, agentID: agentID, chatTaskID: chatTaskID, channelTaskID: channelTaskID, issueTaskID: issueTaskID}
}

func TestListTaskMessagesByUserHidesChatTranscriptFromNonOwner(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	f := seedChatTaskPrivacy(t)
	read := func(userID, taskID string) *testutil.Response {
		req := withURLParam(newRequestAs(userID, http.MethodGet, "/api/tasks/"+taskID+"/messages", nil), "taskId", taskID)
		req = req.WithContext(middleware.SetMemberContext(req.Context(), testWorkspaceID, db.Member{}))
		return testutil.Call(t, testHandler.ListTaskMessagesByUser, req)
	}

	var history []protocol.TaskMessagePayload
	read(f.ownerID, f.chatTaskID).Want(http.StatusOK).JSON(&history)
	if len(history) != 1 || history[0].Content != "private chat transcript" {
		t.Fatalf("owner transcript = %+v, want the one private message", history)
	}
	read(testUserID, f.chatTaskID).Want(http.StatusForbidden)
	read(testUserID, f.issueTaskID).Want(http.StatusOK)
	read(f.ownerID, f.channelTaskID).Want(http.StatusNotFound)
	read(testUserID, f.channelTaskID).Want(http.StatusNotFound)

	// The per-batch realtime lookup must agree with the full scope lookup.
	task, err := testHandler.Queries.GetAgentTask(t.Context(), parseUUID(f.channelTaskID))
	if err != nil {
		t.Fatal(err)
	}
	scope, err := testHandler.TaskService.ResolveTaskScopeChecked(t.Context(), task)
	if err != nil || scope.ChatSessionOwnerID != "" || scope.WorkspaceID != testWorkspaceID {
		t.Fatalf("channel task scope = %+v, err = %v", scope, err)
	}
	target, err := testHandler.Queries.GetTaskMessageReportTarget(t.Context(), task.ID)
	if err != nil || target.ChatSessionOwnerID.Valid || target.ChatSessionWorkspaceID != parseUUID(testWorkspaceID) {
		t.Fatalf("channel message target owner = %v, err = %v", target.ChatSessionOwnerID, err)
	}
}

func TestAgentTaskListsKeepPrivateChatVisibility(t *testing.T) {
	if testHandler == nil {
		t.Skip("database not available")
	}
	f := seedChatTaskPrivacy(t)

	lists := map[string]func(t *testing.T, userID string) []AgentTaskResponse{
		"agent tasks": func(t *testing.T, userID string) []AgentTaskResponse {
			req := withURLParam(newRequestAs(userID, http.MethodGet, "/api/agents/"+f.agentID+"/tasks", nil), "id", f.agentID)
			var tasks []AgentTaskResponse
			testutil.Call(t, testHandler.ListAgentTasks, req).Want(http.StatusOK).JSON(&tasks)
			return tasks
		},
		"workspace snapshot": func(t *testing.T, userID string) []AgentTaskResponse {
			req := newRequestAs(userID, http.MethodGet, "/api/agent-task-snapshot", nil)
			var tasks []AgentTaskResponse
			testutil.Call(t, testHandler.ListWorkspaceAgentTaskSnapshot, req).Want(http.StatusOK).JSON(&tasks)
			return tasks
		},
	}
	for name, list := range lists {
		t.Run(name, func(t *testing.T) {
			byViewer := map[string]map[string]AgentTaskResponse{}
			for _, viewer := range []string{f.ownerID, testUserID} {
				byViewer[viewer] = map[string]AgentTaskResponse{}
				for _, task := range list(t, viewer) {
					byViewer[viewer][task.ID] = task
				}
				if channel := byViewer[viewer][f.channelTaskID]; channel.Result != nil || channel.Error != nil {
					t.Errorf("viewer %s saw the channel task content", viewer)
				}
				if _, ok := byViewer[viewer][f.issueTaskID]; !ok {
					t.Fatalf("viewer %s: issue task missing", viewer)
				}
				_, hasChat := byViewer[viewer][f.chatTaskID]
				wantChat := viewer == f.ownerID || name == "workspace snapshot"
				if hasChat != wantChat {
					t.Fatalf("viewer %s: chat task listed = %v, want %v", viewer, hasChat, wantChat)
				}
			}

			// Run history never returns a result, so there only the error
			// tells an owner's row from a redacted one.
			returnsResult := name != "agent tasks"
			own := byViewer[f.ownerID][f.chatTaskID]
			if name == "workspace snapshot" {
				if own.Result != nil || own.Error != nil {
					t.Fatalf("workspace snapshot exposes chat content to owner: result=%v error=%v", own.Result, own.Error)
				}
			} else if (own.Result != nil) != returnsResult || own.Error == nil || *own.Error != "private chat error" {
				t.Fatalf("owner sees chat task result=%v error=%v, want full content", own.Result, own.Error)
			}
			if name == "workspace snapshot" {
				foreign := byViewer[testUserID][f.chatTaskID]
				if foreign.Result != nil || foreign.Error != nil {
					t.Fatalf("non-owner sees chat task result=%v error=%v, want both redacted", foreign.Result, foreign.Error)
				}
				if foreign.ChatSessionID == "" || foreign.Status != "completed" {
					t.Fatalf("non-owner chat row = %+v, want its metadata kept", foreign)
				}
			}
			issue := byViewer[testUserID][f.issueTaskID]
			if (issue.Result != nil) != returnsResult || issue.Error == nil || *issue.Error != "issue error" {
				t.Fatalf("issue task result=%v error=%v, want it untouched", issue.Result, issue.Error)
			}
		})
	}
}

func TestAgentTaskListPreservesChannelOwnerContent(t *testing.T) {
	for _, source := range []string{"telegram", "zalo"} {
		t.Run(source, func(t *testing.T) {
			f := seedChatTaskPrivacy(t)
			guestID := dbfx.User(t, "Channel guest", source+"-task-guest@example.test")
			sessionID := dbfx.ChatSession(t, f.agentID, testutil.Cols{
				"creator_id":              guestID,
				"zbs_source_channel_type": source,
				"zbs_has_guest_history":   true,
			})
			taskID := dbfx.Task(t, f.agentID, testutil.Cols{
				"runtime_id":      handlerTestRuntimeID(t),
				"chat_session_id": sessionID,
				"status":          "completed",
				"completed_at":    testutil.Raw("now()"),
				"result":          testutil.Raw(`'{"output":"guest reply"}'::jsonb`),
				"error":           "guest error",
			})
			for _, viewer := range []string{f.ownerID, testUserID} {
				req := withURLParam(newRequestAs(viewer, http.MethodGet, "/api/agents/"+f.agentID+"/tasks", nil), "id", f.agentID)
				var tasks []AgentTaskResponse
				testutil.Call(t, testHandler.ListAgentTasks, req).Want(http.StatusOK).JSON(&tasks)
				found := false
				for _, task := range tasks {
					if task.ID != taskID {
						continue
					}
					found = true
					if viewer != f.ownerID {
						t.Fatal("channel task exposed to non-owner")
					}
					if task.Result != nil || task.Error == nil || *task.Error != "guest error" {
						t.Fatalf("channel owner lost authorized content: %+v", task)
					}
				}
				if viewer == f.ownerID && !found {
					t.Fatal("channel owner cannot see guest task")
				}
			}
		})
	}
}

// CancelTaskByUser's chat branch delegates to mayCancelChatTask; the read
// matrix itself lives in TestChatSessionReadAccess.
func TestMayCancelChatTask(t *testing.T) {
	owner := chatReaderTestUUID(1)
	creator := chatReaderTestUUID(2)
	shadowGuest := chatReaderTestUUID(3)
	ownSession := chatReaderTestUUID(10)
	otherSession := chatReaderTestUUID(11)
	ownerID := uuidToString(owner)
	creatorID := uuidToString(creator)
	telegramSrc := pgtype.Text{String: "telegram", Valid: true}

	session := func(id, creatorUUID pgtype.UUID, source pgtype.Text, guest bool) db.ChatSession {
		return db.ChatSession{ID: id, CreatorID: creatorUUID, SourceChannelType: source, HasGuestHistory: guest}
	}
	human := func(userID string) chatReader { return chatReader{UserID: userID, Human: true} }
	agentRun := func(userID string, taskSession pgtype.UUID) chatReader {
		return chatReader{UserID: userID, TaskBound: true, TaskSessionID: taskSession}
	}

	cases := []struct {
		name       string
		reader     chatReader
		session    db.ChatSession
		queuedOnly bool
		want       bool
	}{
		{"creator cancels own web chat task", human(creatorID), session(ownSession, creator, pgtype.Text{}, false), false, true},
		{"creator edits own queued input", human(creatorID), session(ownSession, creator, pgtype.Text{}, false), true, true},
		{"other member denied web chat task", human(ownerID), session(ownSession, creator, pgtype.Text{}, false), false, false},
		{"owner stops guest-started run in telegram session", human(ownerID), session(ownSession, shadowGuest, telegramSrc, true), false, true},
		{"owner cannot rewrite guest's queued input", human(ownerID), session(ownSession, shadowGuest, telegramSrc, true), true, false},
		{"neither creator nor owner denied in telegram session", human(creatorID), session(ownSession, shadowGuest, telegramSrc, true), false, false},
		{"creator excluded after guest history", human(creatorID), session(ownSession, creator, telegramSrc, true), false, false},

		{"task token cancels its own session's task", agentRun(ownerID, ownSession), session(ownSession, owner, pgtype.Text{}, false), false, true},
		{"task token denied another session it created", agentRun(ownerID, ownSession), session(otherSession, owner, pgtype.Text{}, false), false, false},
		{"task token denied owner-visible session", agentRun(ownerID, ownSession), session(otherSession, shadowGuest, telegramSrc, true), false, false},
		{"issue task token denied every chat task", agentRun(ownerID, pgtype.UUID{}), session(ownSession, owner, pgtype.Text{}, false), false, false},
		{"cloud node denied owner branch", chatReader{UserID: ownerID}, session(ownSession, shadowGuest, telegramSrc, true), false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.reader.MayCancelTask(tc.session, ownerID, tc.queuedOnly); got != tc.want {
				t.Fatalf("mayCancelChatTask = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRedactChatTaskContent(t *testing.T) {
	result := "agent final reply"
	errText := "provider detail"
	summary := "user message"
	chat := AgentTaskResponse{
		ID: "t1", AgentID: "a1", Status: "completed", ChatSessionID: "s1", Kind: "chat",
		CreatedAt: "2026-01-01T00:00:00Z", CompletedAt: &summary, FailureReason: "agent_error",
		Result: map[string]any{"output": result}, Error: &errText, TriggerSummary: &summary,
		TriggerCommentContent: summary, HandoffNote: "note", WakeupJoined: "joined",
		WorkDir: "/Users/someone/w", RelativeWorkDir: "w", DurableWorkDir: "/Users/someone/d",
		RelativeDurableWorkDir: "d", BranchName: "b", ChatMessage: summary,
		ChatMessageAttachments: []ChatAttachmentMeta{{ID: "att"}},
		Attribution:            &TaskAttribution{Initiator: &AttributionUser{ID: "guest"}},
	}
	got := redactChatTaskContent(chat)
	if got.Result != nil || got.Error != nil || got.TriggerSummary != nil || got.TriggerCommentContent != "" ||
		got.HandoffNote != "" || got.WakeupJoined != "" || got.WorkDir != "" || got.RelativeWorkDir != "" ||
		got.DurableWorkDir != "" || got.RelativeDurableWorkDir != "" || got.BranchName != "" ||
		got.ChatMessage != "" || got.ChatMessageAttachments != nil || got.Attribution != nil {
		t.Fatalf("chat task content survived redaction: %+v", got)
	}
	if got.ID != "t1" || got.AgentID != "a1" || got.Status != "completed" || got.ChatSessionID != "s1" ||
		got.Kind != "chat" || got.CompletedAt == nil || got.CreatedAt == "" || got.FailureReason != "agent_error" {
		t.Fatalf("redaction dropped presence fields: %+v", got)
	}

	issue := AgentTaskResponse{ID: "t2", Result: map[string]any{"output": "public"}, WorkDir: "/w", Error: &errText}
	if kept := redactChatTaskContent(issue); kept.Result == nil || kept.WorkDir != "/w" || kept.Error == nil {
		t.Fatalf("issue task must be untouched: %+v", kept)
	}
}

func TestPinnedChatEventAudienceLifecycle(t *testing.T) {
	const session = "pinned-session-test"
	if _, ok := PinnedChatEventAudience(session); ok {
		t.Fatal("unpinned session must not resolve")
	}
	release1 := PinChatEventAudience(session, PinnedChatAudience{WorkspaceID: "ws", UserIDs: []string{"u1"}})
	release2 := PinChatEventAudience(session, PinnedChatAudience{WorkspaceID: "ws", UserIDs: []string{"u1"}})
	got, ok := PinnedChatEventAudience(session)
	if !ok || got.WorkspaceID != "ws" || len(got.UserIDs) != 1 || got.UserIDs[0] != "u1" {
		t.Fatalf("pinned audience = %+v, %v", got, ok)
	}
	got.UserIDs[0] = "mutated"
	if again, _ := PinnedChatEventAudience(session); again.UserIDs[0] != "u1" {
		t.Fatal("callers must receive a copy")
	}
	release1()
	release1() // idempotent
	if _, ok := PinnedChatEventAudience(session); !ok {
		t.Fatal("overlapping pin dropped by the first release")
	}
	release2()
	if _, ok := PinnedChatEventAudience(session); ok {
		t.Fatal("released pin still resolves")
	}
}
