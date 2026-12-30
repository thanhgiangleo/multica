package handler

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/zbs/chatpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// gateChatSessionForReader keeps every mutation on the creator-only gate while
// allowing the current agent owner to inspect owner-visible channel transcripts.
// The durable source column is used instead of the live route binding so
// archived history remains visible after an installation is disconnected.
func (h *Handler) gateChatSessionForReader(w http.ResponseWriter, r *http.Request, userID, workspaceID, sessionID string) (db.ChatSession, bool) {
	sessionUUID, ok := parseUUIDOrBadRequest(w, sessionID, "chat session id")
	if !ok {
		return db.ChatSession{}, false
	}
	workspaceUUID, ok := parseUUIDOrBadRequest(w, workspaceID, "workspace id")
	if !ok {
		return db.ChatSession{}, false
	}
	// Upstream rule: a task token's user is its runtime owner whoever started
	// the run, so it only represents that owner when the owner started the run.
	// The ZBS reader policy below narrows further (own session, no guest
	// history); it must never widen what this check refuses.
	if !h.requireChatOwnerAccess(w, r, userID, workspaceID) {
		return db.ChatSession{}, false
	}
	session, err := h.Queries.GetChatSessionInWorkspace(r.Context(), db.GetChatSessionInWorkspaceParams{ID: sessionUUID, WorkspaceID: workspaceUUID})
	if err != nil {
		writeError(w, http.StatusNotFound, "chat session not found")
		return db.ChatSession{}, false
	}
	agent, err := h.Queries.GetAgent(r.Context(), session.AgentID)
	if err != nil {
		writeError(w, http.StatusNotFound, "agent not found")
		return db.ChatSession{}, false
	}
	reader, err := h.chatReaderFromRequest(r, userID)
	if err != nil {
		writeError(w, http.StatusForbidden, "not your chat session")
		return db.ChatSession{}, false
	}
	if session.IsProjectMain && session.ProjectID.Valid &&
		!h.requireProjectVisible(w, r, workspaceID, session.ProjectID, http.StatusNotFound, "chat session not found") {
		return db.ChatSession{}, false
	}
	switch reader.ReadAccess(session, uuidToString(agent.OwnerID)) {
	case chatpolicy.AsCreator:
		actorType, actorID := h.resolveActor(r, userID, workspaceID)
		if !h.canAccessPrivateAgent(r.Context(), agent, actorType, actorID, workspaceID) {
			writeError(w, http.StatusForbidden, "you do not have access to this agent")
			return db.ChatSession{}, false
		}
		return session, true
	case chatpolicy.AsOwner:
		return session, true
	default:
		writeError(w, http.StatusForbidden, "not your chat session")
		return db.ChatSession{}, false
	}
}

// chatReader is the HTTP chat actor; the fork policy lives in zbs/chatpolicy.
type chatReader = chatpolicy.Reader

// chatReaderFromRequest classifies the actor. X-Actor-Source and X-Task-ID are
// server-set by the auth middleware (client values are stripped), so they are
// authoritative here. A task-token request whose task cannot be resolved is an
// error: the caller must deny rather than fall back to owner authority.
func (h *Handler) chatReaderFromRequest(r *http.Request, userID string) (chatReader, error) {
	reader := chatReader{UserID: userID, Human: !isMachineCredentialActor(r)}
	if r.Header.Get("X-Actor-Source") != "task_token" {
		return reader, nil
	}
	reader.TaskBound = true
	taskUUID, err := util.ParseUUID(r.Header.Get("X-Task-ID"))
	if err != nil {
		return chatReader{}, err
	}
	task, err := h.Queries.GetAgentTask(r.Context(), taskUUID)
	if err != nil {
		return chatReader{}, err
	}
	if agentID := r.Header.Get("X-Agent-ID"); agentID != "" && uuidToString(task.AgentID) != agentID {
		return chatReader{}, errors.New("task token agent does not own its task")
	}
	reader.TaskSessionID = task.ChatSessionID
	return reader, nil
}

func (h *Handler) gatePublicChatSessionForReader(w http.ResponseWriter, r *http.Request, userID, workspaceID, sessionID string) (db.ChatSession, bool) {
	session, ok := h.gateChatSessionForReader(w, r, userID, workspaceID, sessionID)
	if !ok {
		return db.ChatSession{}, false
	}
	if _, err := h.Queries.GetPublicChatSessionInWorkspace(r.Context(), db.GetPublicChatSessionInWorkspaceParams{ID: session.ID, WorkspaceID: session.WorkspaceID}); err != nil {
		writeError(w, http.StatusNotFound, "chat session not found")
		return db.ChatSession{}, false
	}
	return session, true
}

// PinnedChatAudience is a chat event audience computed by a handler from a
// session row it is about to delete, for the post-commit events of that
// delete. Candidates are still filtered by workspace membership downstream.
type PinnedChatAudience struct {
	WorkspaceID string
	UserIDs     []string
}

var (
	pinnedChatAudiencesMu sync.Mutex
	pinnedChatAudiences   = map[string]pinnedChatAudienceEntry{}
)

type pinnedChatAudienceEntry struct {
	audience PinnedChatAudience
	refs     int
}

// PinChatEventAudience makes PinnedChatEventAudience answer for sessionID until
// the returned release runs. Pins are reference counted so overlapping
// publishes for the same session cannot drop each other's audience.
func PinChatEventAudience(sessionID string, audience PinnedChatAudience) func() {
	pinnedChatAudiencesMu.Lock()
	entry := pinnedChatAudiences[sessionID]
	entry.audience = audience
	entry.refs++
	pinnedChatAudiences[sessionID] = entry
	pinnedChatAudiencesMu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			pinnedChatAudiencesMu.Lock()
			defer pinnedChatAudiencesMu.Unlock()
			entry, ok := pinnedChatAudiences[sessionID]
			if !ok {
				return
			}
			entry.refs--
			if entry.refs <= 0 {
				delete(pinnedChatAudiences, sessionID)
				return
			}
			pinnedChatAudiences[sessionID] = entry
		})
	}
}

// PinnedChatEventAudience returns the audience a handler pinned for a session
// whose row it has deleted. The realtime resolver consults it only when the
// session row is gone; an unpinned missing session stays unresolvable, so the
// event is dropped (fail closed).
func PinnedChatEventAudience(sessionID string) (PinnedChatAudience, bool) {
	pinnedChatAudiencesMu.Lock()
	defer pinnedChatAudiencesMu.Unlock()
	entry, ok := pinnedChatAudiences[sessionID]
	if !ok {
		return PinnedChatAudience{}, false
	}
	return PinnedChatAudience{
		WorkspaceID: entry.audience.WorkspaceID,
		UserIDs:     append([]string(nil), entry.audience.UserIDs...),
	}, true
}

func chatAccessMode(readOnly bool) string {
	if readOnly {
		return "viewer"
	}
	return "owner"
}

// creatorKeepsChatAccess applies the fork's creator fence. A task-token actor
// is pinned to its own task's session. Once a guest has written, only a human
// current agent owner keeps creator access; an agent run authenticated as the
// owner does not.
func (h *Handler) creatorKeepsChatAccess(r *http.Request, userID string, session db.ChatSession) bool {
	reader, err := h.chatReaderFromRequest(r, userID)
	if err != nil || !reader.OwnsTaskSession(session.ID) {
		return false
	}
	if !session.HasGuestHistory {
		return true
	}
	if !reader.Human {
		return false
	}
	agent, err := h.Queries.GetAgent(r.Context(), session.AgentID)
	return err == nil && uuidToString(agent.OwnerID) == userID
}

// pendingChatTaskVisible reports whether a pending task of the caller's own
// chat session may be listed. A creator is not a reader once a guest has
// joined the session, so this checks the durable session fence, not the
// sender of the task. An error means access could not be checked.
func (h *Handler) pendingChatTaskVisible(ctx context.Context, reader chatReader, workspaceID, userID string, sessionID pgtype.UUID) (bool, error) {
	session, err := h.Queries.GetChatSessionInWorkspace(ctx, db.GetChatSessionInWorkspaceParams{
		ID: sessionID, WorkspaceID: parseUUID(workspaceID),
	})
	if err != nil {
		return false, err
	}
	if !reader.ListVisible(session.ID, session.CreatorID, session.HasGuestHistory) {
		return false, nil
	}
	if !session.HasGuestHistory {
		return true, nil
	}
	agent, err := h.Queries.GetAgent(ctx, session.AgentID)
	if err != nil {
		return false, err
	}
	return uuidToString(agent.OwnerID) == userID, nil
}

// mayCancelChatTask applies the chat read rule to cancellation: the creator
// (while no guest has written, or when the creator is the current human agent
// owner) may cancel; the current human agent owner may also stop a run in an
// owner-visible channel session (guest-started runs are created by the
// guest's shadow user, so the creator branch never reaches the owner). A
// task-token actor is pinned to its own task's session. Everyone else,
// including other workspace members, is denied.
func (h *Handler) mayCancelChatTask(r *http.Request, userID string, cs db.ChatSession, queuedOnly bool) bool {
	reader, err := h.chatReaderFromRequest(r, userID)
	if err != nil {
		return false
	}
	agentOwnerID := ""
	if agent, err := h.Queries.GetAgent(r.Context(), cs.AgentID); err == nil {
		agentOwnerID = uuidToString(agent.OwnerID)
	} else if cs.HasGuestHistory || chatpolicy.OwnerVisibleSource(cs) {
		// Owner identity decides these sessions; without it, deny.
		return false
	}
	return reader.MayCancelTask(cs, agentOwnerID, queuedOnly)
}

// chatSessionDeletable refuses a permanent delete of an owner-visible channel
// conversation, which must be archived instead.
func chatSessionDeletable(w http.ResponseWriter, session db.ChatSession) bool {
	if chatpolicy.OwnerVisibleSource(session) {
		writeError(w, http.StatusConflict, "Channel conversations must be archived and cannot be permanently deleted")
		return false
	}
	return true
}

// pinDeletedChatAudience pins the realtime audience of a chat session that is
// being deleted, since the audience is resolved through the row that is
// going away. loadChatSessionForUser proved the deleter is its creator (and,
// once a guest wrote, its current human owner), and owner-visible channel
// sessions are refused by chatSessionDeletable, so the creator is the whole
// audience. The bus delivers synchronously, so the pin only needs to live for
// the post-delete publishes; call the returned release when they are done.
func pinDeletedChatAudience(session db.ChatSession) func() {
	return PinChatEventAudience(uuidToString(session.ID), PinnedChatAudience{
		WorkspaceID: uuidToString(session.WorkspaceID),
		UserIDs:     []string{uuidToString(session.CreatorID)},
	})
}

// taskAttachmentInContext narrows a task-bound read to the media the task's
// own transcript can show. A channel task (one with a context generation)
// sees only the messages of that generation — the same window chatMessageHistory
// serves it — so in a shared group session a guest-triggered run cannot fetch
// media posted before its generation or into another turn. A task may always
// read what it uploaded itself, bound or not yet bound to its reply. Sessions
// without a generation (web chat) keep the whole-session transcript, matching
// the unfiltered history read. Any lookup failure denies.
func (h *Handler) taskAttachmentInContext(r *http.Request, att db.Attachment) bool {
	taskID, err := util.ParseUUID(r.Header.Get("X-Task-ID"))
	if err != nil {
		return false
	}
	task, err := h.Queries.GetAgentTask(r.Context(), taskID)
	if err != nil {
		return false
	}
	return taskAttachmentReadDecision(task, att, func(revision int64) (bool, error) {
		return h.Queries.IsAttachmentInChannelContext(r.Context(), db.IsAttachmentInChannelContextParams{
			AttachmentID:           att.ID,
			ChatSessionID:          task.ChatSessionID,
			ChannelContextRevision: revision,
		})
	})
}

// taskAttachmentReadDecision is the pure rule behind taskAttachmentInContext;
// inContext is consulted only for a channel task's foreign attachments.
func taskAttachmentReadDecision(task db.AgentTaskQueue, att db.Attachment, inContext func(revision int64) (bool, error)) bool {
	if !task.ChatSessionID.Valid || !att.ChatSessionID.Valid || task.ChatSessionID.Bytes != att.ChatSessionID.Bytes {
		return false
	}
	if att.TaskID.Valid && task.ID.Valid && att.TaskID.Bytes == task.ID.Bytes {
		return true
	}
	if !task.ChannelContextRevision.Valid {
		return true
	}
	ok, err := inContext(task.ChannelContextRevision.Int64)
	return err == nil && ok
}

func (h *Handler) canReadChatAttachment(r *http.Request, userID string, att db.Attachment) bool {
	if !att.ChatSessionID.Valid {
		return true
	}
	ctx := r.Context()
	session, err := h.Queries.GetChatSessionInWorkspace(ctx, db.GetChatSessionInWorkspaceParams{
		ID: att.ChatSessionID, WorkspaceID: att.WorkspaceID,
	})
	if err != nil {
		return false
	}
	agent, err := h.Queries.GetAgent(ctx, session.AgentID)
	if err != nil {
		return false
	}
	reader, err := h.chatReaderFromRequest(r, userID)
	if err != nil {
		return false
	}
	workspaceID := uuidToString(session.WorkspaceID)
	if reader.TaskBound {
		// An agent run reads only the media of its own task's conversation —
		// the attachments its prompt hands it, including a guest's uploads.
		// It never inherits the owner's view of other owner-visible sessions.
		if !reader.OwnsTaskSession(session.ID) {
			return false
		}
		if !h.taskAttachmentInContext(r, att) {
			return false
		}
		actorType, actorID := h.resolveActor(r, userID, workspaceID)
		return h.canAccessPrivateAgent(ctx, agent, actorType, actorID, workspaceID)
	}
	switch reader.ReadAccess(session, uuidToString(agent.OwnerID)) {
	case chatpolicy.AsCreator:
		// Match the transcript read gate: retaining a session or attachment ID
		// must not let a creator keep reading after their agent access is
		// revoked.
		actorType, actorID := h.resolveActor(r, userID, workspaceID)
		return h.canAccessPrivateAgent(ctx, agent, actorType, actorID, workspaceID)
	case chatpolicy.AsOwner:
		return true
	default:
		return false
	}
}

// chatAttachmentReadable applies the chat read rule to a chat attachment
// loaded by id. Attachments outside a chat pass. An unauthenticated request
// is refused by requireUserID; a reader the rule denies sees 404 so the route
// does not reveal the attachment.
func (h *Handler) chatAttachmentReadable(w http.ResponseWriter, r *http.Request, att db.Attachment) bool {
	if !att.ChatSessionID.Valid {
		return true
	}
	userID, authenticated := requireUserID(w, r)
	if !authenticated {
		return false
	}
	if !h.canReadChatAttachment(r, userID, att) {
		writeError(w, http.StatusNotFound, "attachment not found")
		return false
	}
	return true
}

// chatAttachmentDeletable refuses a permanent delete of an attachment in an
// owner-visible channel conversation. Attachments outside a chat pass.
func (h *Handler) chatAttachmentDeletable(w http.ResponseWriter, r *http.Request, att db.Attachment) bool {
	if !att.ChatSessionID.Valid {
		return true
	}
	session, err := h.Queries.GetChatSessionInWorkspace(r.Context(), db.GetChatSessionInWorkspaceParams{
		ID: att.ChatSessionID, WorkspaceID: att.WorkspaceID,
	})
	if err != nil {
		writeError(w, http.StatusNotFound, "attachment not found")
		return false
	}
	if chatpolicy.OwnerVisibleSource(session) {
		writeError(w, http.StatusConflict, "Channel conversation attachments cannot be permanently deleted")
		return false
	}
	return true
}

// hideChatTasksFromMachines drops chat runs from an agent task page fetched
// for a machine credential. ViewerID is the token's user, so a task token or
// cloud node PAT would otherwise inherit the owner's view of channel and
// guest chat runs. Machine credentials see issue runs only; callers compute
// the cursor from the unfiltered page so pagination still advances.
// redactProjectChannelTasks strips the content of project discussion runs: a
// channel has no transcript owner, whoever happens to be its creator row.
func (h *Handler) redactProjectChannelTasks(ctx context.Context, tasks []db.AgentTaskQueue, resp []AgentTaskResponse) error {
	channel := map[pgtype.UUID]bool{}
	for i, t := range tasks {
		if !t.ChatSessionID.Valid {
			continue
		}
		is, seen := channel[t.ChatSessionID]
		if !seen {
			session, err := h.Queries.GetChatSession(ctx, t.ChatSessionID)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			is = err == nil && session.IsProjectChannel
			channel[t.ChatSessionID] = is
		}
		if is {
			resp[i] = redactChatTaskContent(resp[i])
		}
	}
	return nil
}

func hideChatTasksFromMachines(r *http.Request, tasks []db.AgentTaskQueue) []db.AgentTaskQueue {
	if !isMachineCredentialActor(r) {
		return tasks
	}
	return slices.DeleteFunc(tasks, func(t db.AgentTaskQueue) bool { return t.ChatSessionID.Valid })
}
