package handler

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

// DeleteChatTurnResponse is what a deleted turn leaves behind.
type DeleteChatTurnResponse struct {
	// DeletedMessageIDs names the chat_message rows removed; peers use it to
	// drop exactly those rows from their caches.
	DeletedMessageIDs []string `json:"deleted_message_ids"`
	RetiredSessions   int64    `json:"retired_sessions"`
}

// DeleteChatTurn removes one finished chat turn — its user input, its reply
// (or failure bubble), and its execution transcript — and retires the
// provider sessions the turn polluted, so the next turn resumes the last
// healthy session instead of replaying the poisoned history.
//
// A failed turn can leave the model's context structurally broken (an
// unmatched tool_result, a half-written block). Deleting the visible rows
// alone would not help: the provider session still carries them, and the
// next turn resumes that session and fails again. The session retirement
// reuses the existing claim-time filters, so no new resume path exists that
// a later cleanup can miss.
//
// A turn that is still queued, dispatched, running, or waiting for a local
// directory is refused: its transcript is still being written and its
// session is the one that will answer the user's next message.
func (h *Handler) DeleteChatTurn(w http.ResponseWriter, r *http.Request) {
	// Backstop for the router's RequireHumanActor: a task token or cloud node
	// PAT acts as the runtime owner, and deleting a turn rewrites the context
	// the agent is given. Only a person may do it.
	if IsMachineCredentialActor(r) {
		writeError(w, http.StatusForbidden, humanActorOnlyMessage)
		return
	}
	userID, ok := requireUserID(w, r)
	if !ok {
		return
	}
	workspaceID := ctxWorkspaceID(r.Context())
	sessionID := chi.URLParam(r, "sessionId")
	messageID := chi.URLParam(r, "messageId")

	session, ok := h.loadChatSessionForUser(w, r, userID, workspaceID, sessionID)
	if !ok {
		return
	}

	messageUUID, ok := parseUUIDOrBadRequest(w, messageID, "message id")
	if !ok {
		return
	}

	tx, err := h.TxStarter.Begin(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}
	defer tx.Rollback(r.Context())
	qtx := h.Queries.WithTx(tx)

	// Lock the chat session row first, in the same mode the delete path uses,
	// so a concurrent SendChatMessage cannot enqueue a turn on the session we
	// are rewriting. The agent row is locked second, matching the
	// claim/enqueue order (agent before task suffixes).
	if _, err := qtx.LockChatSessionForDelete(r.Context(), session.ID); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}
	if _, err := qtx.GetAgentForClaimUpdate(r.Context(), session.AgentID); err != nil {
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}

	// Read the message inside the transaction: a concurrent send can seal a
	// trailing message to a new task, and the task this turn is deleted for
	// must be the one the message owns now, not the one it owned when the
	// request arrived.
	message, err := qtx.GetChatMessage(r.Context(), messageUUID)
	if err != nil {
		if isNotFound(err) {
			writeError(w, http.StatusNotFound, "chat message not found")
		} else {
			writeError(w, http.StatusInternalServerError, "failed to load chat message")
		}
		return
	}
	if message.ChatSessionID != session.ID {
		writeError(w, http.StatusNotFound, "chat message not found")
		return
	}
	// A message that owns no task is not a turn: nothing executed for it, so
	// there is no transcript and no session to retire.
	if !message.TaskID.Valid {
		writeError(w, http.StatusBadRequest, "message has no turn")
		return
	}

	task, err := qtx.GetAgentTask(r.Context(), message.TaskID)
	if err != nil {
		if isNotFound(err) {
			writeError(w, http.StatusNotFound, "chat turn no longer exists")
		} else {
			writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		}
		return
	}
	switch task.Status {
	case "queued", "dispatched", "running", "waiting_local_directory", "deferred":
		writeError(w, http.StatusConflict, "turn is still in progress")
		return
	case "completed", "failed", "cancelled":
	default:
		writeError(w, http.StatusConflict, "turn has not finished yet")
		return
	}

	// The turn's message ids, for the delete and for the broadcast.
	messageIDs, err := qtx.DeleteChatMessageIDs(r.Context(), db.DeleteChatMessageIDsParams{
		ChatSessionID: session.ID,
		TaskID:        task.ID,
	})
	if err != nil {
		slog.Error("delete chat turn: list message ids failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}

	// Prune the no-FK tables that key off the turn's rows. chat_wakeup has no
	// chat_message FK either, and a wakeup anchored on a deleted message would
	// fire against a turn that no longer exists.
	if ids, err := qtx.ListChatTurnWakeupIDs(r.Context(), db.ListChatTurnWakeupIDsParams{
		ChatSessionID: session.ID,
		SourceTaskID:  task.ID,
	}); err == nil {
		for _, id := range ids {
			if err := qtx.DeleteChatWakeupByID(r.Context(), id); err != nil {
				slog.Error("delete chat turn: prune wakeup failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
				writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
				return
			}
		}
	} else {
		slog.Error("delete chat turn: list wakeups failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}
	if err := qtx.DeleteChatMessageUserStatesByMessageIDs(r.Context(), messageIDs); err != nil {
		slog.Error("delete chat turn: prune triage states failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}
	if err := qtx.DeleteChatTaskSupplementsByTask(r.Context(), task.ID); err != nil {
		slog.Error("delete chat turn: prune supplements failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}
	if err := qtx.DeleteChatDraftRestoresByTask(r.Context(), task.ID); err != nil {
		slog.Error("delete chat turn: prune draft restores failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}

	// The transcript first (its rows also record the run's steps), then the
	// message rows. Attachments cascade off the messages.
	if err := qtx.DeleteTaskMessagesByTasks(r.Context(), []pgtype.UUID{task.ID}); err != nil {
		slog.Error("delete chat turn: clear transcript failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}
	if err := qtx.DeleteChatTurnMessages(r.Context(), db.DeleteChatTurnMessagesParams{
		ChatSessionID: session.ID,
		TaskID:        task.ID,
	}); err != nil {
		slog.Error("delete chat turn: delete messages failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}

	// Retire the poisoned sessions. A later task that completed on top of
	// this turn's session still carries its lines, so it retires as well.
	deleted, err := qtx.RetireChatTurnSessions(r.Context(), db.RetireChatTurnSessionsParams{
		ChatSessionID: session.ID,
		ID:            task.ID,
	})
	if err != nil {
		slog.Error("delete chat turn: retire sessions failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}
	// Drop the resume pointer if it named one of the retired sessions, so the
	// next claim falls back to the last healthy one.
	if err := qtx.ClearChatSessionRetiredPointer(r.Context(), session.ID); err != nil {
		slog.Error("delete chat turn: clear pointer failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}

	// Record the purge like the transcript-purge path does, so a late transcript
	// flush from the daemon is dropped instead of resurfacing.
	if _, err := qtx.MarkTaskTranscriptPurged(r.Context(), db.MarkTaskTranscriptPurgedParams{
		ID:       task.ID,
		PurgedBy: parseUUID(userID),
	}); err != nil {
		slog.Error("delete chat turn: mark purged failed", "chat_session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}

	if err := tx.Commit(r.Context()); err != nil {
		slog.Warn("commit chat turn delete failed", "session_id", uuidToString(session.ID), "task_id", uuidToString(task.ID), "error", err)
		writeError(w, http.StatusInternalServerError, "failed to delete chat turn")
		return
	}

	resolvedSessionID := uuidToString(session.ID)
	deletedMessageIDs := make([]string, 0, len(messageIDs))
	for _, id := range messageIDs {
		deletedMessageIDs = append(deletedMessageIDs, uuidToString(id))
	}
	h.publishChat(protocol.EventChatTurnDeleted, workspaceID, "member", userID, resolvedSessionID, protocol.ChatTurnDeletedPayload{
		ChatSessionID: resolvedSessionID,
		MessageIDs:    deletedMessageIDs,
		TurnTaskID:    uuidToString(task.ID),
	})
	// The session's list preview (and, after clearing the pointer, its
	// unread count) can change, so refresh the session row too.
	h.publishChat(protocol.EventChatSessionUpdated, workspaceID, "member", userID, resolvedSessionID, protocol.ChatSessionUpdatedPayload{
		ChatSessionID: resolvedSessionID,
		Title:         session.Title,
		UpdatedAt:     timestampToString(session.UpdatedAt),
	})

	slog.Info("chat turn deleted",
		"workspace_id", workspaceID,
		"chat_session_id", resolvedSessionID,
		"task_id", uuidToString(task.ID),
		"user_id", userID,
		"retired_sessions", deleted,
	)
	writeJSON(w, http.StatusOK, DeleteChatTurnResponse{DeletedMessageIDs: deletedMessageIDs, RetiredSessions: deleted})
}
