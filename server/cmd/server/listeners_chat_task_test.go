package main

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/realtime"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

// A chat task's transcript frames carry agent text and tool input/output. They
// must reach only the chat audience, never the workspace room.
func TestRegisterListeners_ChatTaskMessageReachesOnlyChatAudience(t *testing.T) {
	bus := events.New()
	fb := &fakeBroadcaster{}
	registerListeners(bus, fb, fixedChatAudienceResolver{audience: chatEventAudience{
		WorkspaceID: "ws-1",
		UserIDs:     []string{"owner-1"},
	}})

	bus.Publish(events.Event{
		Type: protocol.EventTaskMessage, WorkspaceID: "ws-1", ActorType: "system",
		TaskID: "task-1", ChatSessionID: "chat-1",
		Payload: protocol.TaskMessagePayload{
			TaskID: "task-1", Seq: 1, Type: "tool_use", Tool: "bash",
			Input: map[string]any{"command": "private guest input"},
		},
	})

	if len(fb.workspaceCalls) != 0 || len(fb.scopeCalls) != 1 || fb.broadcastCalled != 0 {
		t.Fatalf("chat task:message escaped targeted fanout: workspace=%+v scope=%+v broadcast=%d",
			fb.workspaceCalls, fb.scopeCalls, fb.broadcastCalled)
	}
	if len(fb.userCalls) != 0 {
		t.Fatalf("chat task:message used cross-workspace user fanout: %+v", fb.userCalls)
	}
	if len(fb.scopeCalls) != 1 || fb.scopeCalls[0].scopeType != realtime.ScopeWorkspaceMember || fb.scopeCalls[0].scopeID != realtime.WorkspaceMemberScopeID("ws-1", "owner-1") {
		t.Fatalf("chat task:message audience = %+v, want owner-1 on ws-1 only", fb.scopeCalls)
	}
	// Clients decode the same frame shape they used to get from the room.
	var frame struct {
		Type    string                      `json:"type"`
		Payload protocol.TaskMessagePayload `json:"payload"`
	}
	if err := json.Unmarshal(fb.scopeCalls[0].msg, &frame); err != nil {
		t.Fatalf("decode frame: %v", err)
	}
	if frame.Type != protocol.EventTaskMessage || frame.Payload.TaskID != "task-1" || frame.Payload.Tool != "bash" {
		t.Fatalf("frame = %+v", frame)
	}
}

// A lookup failure cannot prove who may read the transcript: drop the frame.
func TestRegisterListeners_ChatTaskMessageFailsClosedOnAudienceError(t *testing.T) {
	bus := events.New()
	fb := &fakeBroadcaster{}
	registerListeners(bus, fb, fixedChatAudienceResolver{err: errors.New("lookup failed")})

	bus.Publish(events.Event{
		Type: protocol.EventTaskMessage, WorkspaceID: "ws-1",
		TaskID: "task-1", ChatSessionID: "chat-1",
		Payload: protocol.TaskMessagePayload{TaskID: "task-1", Type: "text", Content: "private"},
	})

	if len(fb.workspaceCalls) != 0 || len(fb.userCalls) != 0 || len(fb.scopeCalls) != 0 {
		t.Fatalf("failed audience lookup leaked: workspace=%+v user=%+v", fb.workspaceCalls, fb.userCalls)
	}
}

// An audience from another workspace must not receive the frame either.
func TestRegisterListeners_ChatTaskMessageDropsCrossWorkspaceAudience(t *testing.T) {
	bus := events.New()
	fb := &fakeBroadcaster{}
	registerListeners(bus, fb, fixedChatAudienceResolver{audience: chatEventAudience{
		WorkspaceID: "ws-other", UserIDs: []string{"creator-1"},
	}})

	bus.Publish(events.Event{
		Type: protocol.EventTaskMessage, WorkspaceID: "ws-1",
		TaskID: "task-1", ChatSessionID: "chat-1",
		Payload: protocol.TaskMessagePayload{TaskID: "task-1", Type: "text", Content: "private"},
	})

	if len(fb.workspaceCalls) != 0 || len(fb.userCalls) != 0 || len(fb.scopeCalls) != 0 {
		t.Fatalf("cross-workspace audience leaked: workspace=%+v user=%+v", fb.workspaceCalls, fb.userCalls)
	}
}

// Issue tasks keep the workspace fanout the live issue timeline depends on.
func TestRegisterListeners_IssueTaskMessageStillBroadcastsToWorkspace(t *testing.T) {
	bus := events.New()
	fb := &fakeBroadcaster{}
	registerListeners(bus, fb, fixedChatAudienceResolver{audience: chatEventAudience{
		WorkspaceID: "ws-1", UserIDs: []string{"creator-1"},
	}})

	bus.Publish(events.Event{
		Type: protocol.EventTaskMessage, WorkspaceID: "ws-1", TaskID: "task-1",
		Payload: protocol.TaskMessagePayload{TaskID: "task-1", IssueID: "issue-1", Type: "text", Content: "public"},
	})

	if len(fb.workspaceCalls) != 1 || fb.workspaceCalls[0].workspaceID != "ws-1" {
		t.Fatalf("issue task:message workspace fanout = %+v, want ws-1 once", fb.workspaceCalls)
	}
	if len(fb.userCalls) != 0 || len(fb.scopeCalls) != 0 {
		t.Fatalf("issue task:message unexpectedly targeted users: %+v %+v", fb.userCalls, fb.scopeCalls)
	}
}

// Lifecycle frames whose producer put chat_session_id only in the payload still
// carry workspace presence metadata, without transcript content.
func TestRegisterListeners_ChatTaskLifecyclePayloadHintRoutesToAudience(t *testing.T) {
	for _, eventType := range []string{
		protocol.EventTaskDispatch, protocol.EventTaskQueued, protocol.EventTaskRunning,
		protocol.EventTaskCompleted, protocol.EventTaskFailed, protocol.EventTaskCancelled,
		protocol.EventTaskProgress,
	} {
		t.Run(eventType, func(t *testing.T) {
			bus := events.New()
			fb := &fakeBroadcaster{}
			registerListeners(bus, fb, fixedChatAudienceResolver{audience: chatEventAudience{
				WorkspaceID: "ws-1", UserIDs: []string{"creator-1", "owner-1"},
			}})

			bus.Publish(events.Event{
				Type: eventType, WorkspaceID: "ws-1", TaskID: "task-1",
				Payload: map[string]any{"task_id": "task-1", "chat_session_id": "chat-1"},
			})

			if len(fb.workspaceCalls) != 1 || fb.workspaceCalls[0].workspaceID != "ws-1" {
				t.Fatalf("%s lifecycle metadata fanout = %+v, want ws-1 once", eventType, fb.workspaceCalls)
			}
			if len(fb.userCalls) != 0 {
				t.Fatalf("%s used cross-workspace user fanout: %+v", eventType, fb.userCalls)
			}
			if len(fb.scopeCalls) != 0 {
				t.Fatalf("%s lifecycle used targeted fanout: %+v", eventType, fb.scopeCalls)
			}
			var frame struct {
				Payload map[string]any `json:"payload"`
			}
			if err := json.Unmarshal(fb.workspaceCalls[0].msg, &frame); err != nil {
				t.Fatal(err)
			}
			if len(frame.Payload) != 2 || frame.Payload["task_id"] != "task-1" || frame.Payload["chat_session_id"] != "chat-1" {
				t.Fatalf("%s lifecycle metadata = %#v", eventType, frame.Payload)
			}
		})
	}
}

func TestChatSessionRoutingID(t *testing.T) {
	cases := []struct {
		name string
		e    events.Event
		want string
	}{
		{"envelope wins", events.Event{Type: protocol.EventTaskMessage, ChatSessionID: "chat-1"}, "chat-1"},
		{"task payload fallback", events.Event{Type: protocol.EventTaskDispatch, Payload: map[string]any{"chat_session_id": "chat-2"}}, "chat-2"},
		{"non-task payload ignored", events.Event{Type: protocol.EventIssueUpdated, Payload: map[string]any{"chat_session_id": "chat-3"}}, ""},
		{"issue task", events.Event{Type: protocol.EventTaskMessage, Payload: protocol.TaskMessagePayload{TaskID: "t"}}, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := chatSessionRoutingID(tc.e); got != tc.want {
				t.Fatalf("chatSessionRoutingID = %q, want %q", got, tc.want)
			}
		})
	}
}
