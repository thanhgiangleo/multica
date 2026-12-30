package engine

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/zbs/guestpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// senderMayInvoke applies the agent invocation policy to the resolved sender.
// The channel guest resolver checked the active installation and exact grant.
// The grant only admits the guest; the agent's invocation policy still
// applies, with the guest treated as an ordinary member (never the owner,
// never a listed target). A task layer that cannot answer denies.
func (r *Router) senderMayInvoke(ctx context.Context, msg channel.InboundMessage, inst ResolvedInstallation, identity ResolvedIdentity) (bool, error) {
	if identity.Kind != SenderGuest {
		return r.tasks.MemberMayInvokeAgent(ctx, inst.AgentID, identity.UserID)
	}
	if identity.GrantGeneration <= 0 || !guestpolicy.ChannelAdmitsGuests(string(msg.Source.ChannelType)) {
		return false, nil
	}
	checker, ok := r.tasks.(guestInvokeChecker)
	if !ok {
		return false, nil
	}
	return checker.GuestMayInvokeAgent(ctx, inst.AgentID)
}

// guestSentMemberCommand reports a member-only command from a guest, which
// must be denied before any durable chat or issue write.
func guestSentMemberCommand(msg channel.InboundMessage, identity ResolvedIdentity) bool {
	if identity.Kind != SenderGuest {
		return false
	}
	_, issueCommand := ParseIssueCommand(msg.CommandText)
	return issueCommand
}

// prepareStartedRun prepares the first run of a new Chat route for the
// sender's trust class.
func (r *Router) prepareStartedRun(ctx context.Context, inst ResolvedInstallation, identity ResolvedIdentity) (service.PreparedChatTaskEnqueue, error) {
	var prepared service.PreparedChatTaskEnqueue
	var err error
	if identity.Kind == SenderGuest {
		guestTasks, ok := r.tasks.(guestTaskEnqueuer)
		if !ok {
			return service.PreparedChatTaskEnqueue{}, service.ErrGuestGrantInactive
		}
		prepared, err = guestTasks.PrepareGuestChatTaskEnqueue(ctx, inst.AgentID, guestFence(inst, identity))
	} else {
		prepared, err = r.tasks.PrepareChatTaskEnqueue(ctx, inst.AgentID, identity.UserID)
	}
	if err != nil {
		return service.PreparedChatTaskEnqueue{}, fmt.Errorf("prepare started chat task: %w", err)
	}
	return prepared, nil
}

// enqueuePreparedStartedRun enqueues the run prepared by prepareStartedRun in
// the route-creation transaction.
func (r *Router) enqueuePreparedStartedRun(ctx context.Context, tx pgx.Tx, session db.ChatSession, inst ResolvedInstallation, identity ResolvedIdentity, prepared service.PreparedChatTaskEnqueue) (db.AgentTaskQueue, error) {
	if identity.Kind == SenderGuest {
		return r.tasks.(guestTaskEnqueuer).EnqueuePreparedGuestChannelChatTaskInTx(ctx, tx, session, guestFence(inst, identity), prepared)
	}
	return r.tasks.EnqueuePreparedChannelChatTaskInTx(ctx, tx, session, identity.UserID, false, 1, prepared)
}

// sealOtherRunClass flushes a window armed by another trust class before this
// message exists, so no run answers another class's message.
func (r *Router) sealOtherRunClass(sessionID pgtype.UUID, inst ResolvedInstallation, identity ResolvedIdentity) {
	if r.batcher != nil {
		r.batcher.FlushOtherClass(keyForSession(sessionID)+":", runClassFor(inst, identity))
	}
}

// mediaUploaderType reports the uploader type for detached media, and whether
// it may still be bound: guest media cannot be bound after revocation or
// re-pair.
func (r *Router) mediaUploaderType(ctx context.Context, inst ResolvedInstallation, identity ResolvedIdentity) (string, bool) {
	if identity.Kind != SenderGuest {
		return "member", true
	}
	checker, ok := r.tasks.(interface {
		GuestTaskFenceActive(context.Context, service.GuestTaskFence) (bool, error)
	})
	if !ok {
		return "", false
	}
	active, err := checker.GuestTaskFenceActive(ctx, guestFence(inst, identity))
	if err != nil || !active {
		return "", false
	}
	return "guest", true
}

// enqueueChatRun enqueues a debounced Chat run under the trust class it was
// scheduled as.
func (r *Router) enqueueChatRun(ctx context.Context, session db.ChatSession, initiatorUserID pgtype.UUID, guest service.GuestTaskFence, forceFresh bool, contextRevision int64, bindingID pgtype.UUID, routeRevision int64) (db.AgentTaskQueue, error) {
	if guest.Valid() {
		guestTasks, ok := r.tasks.(guestTaskEnqueuer)
		if !ok {
			return db.AgentTaskQueue{}, service.ErrGuestGrantInactive
		}
		return guestTasks.EnqueueGuestChannelChatTask(ctx, session, guest, forceFresh, contextRevision, bindingID, routeRevision)
	}
	return r.tasks.EnqueueChannelChatTask(ctx, session, initiatorUserID, forceFresh, contextRevision, bindingID, routeRevision)
}

// guestRunRefused reports an enqueue refusal expected after the owner narrows
// the agent or revokes the guest during the debounce window.
func guestRunRefused(err error) bool {
	return errors.Is(err, service.ErrGuestAgentNotShared) || errors.Is(err, service.ErrGuestGrantInactive)
}

// logGuestRunRefused records a guest run refused at enqueue. The guest is
// refused silently.
func (r *Router) logGuestRunRefused(sessionID pgtype.UUID, err error) {
	r.logger.Info("channel router: guest run refused at enqueue",
		"chat_session_id", uuidString(sessionID), "err", err.Error())
}

// runClass is the trust class a run executes as. Members share one class:
// every member message already passed its own invoke gate and the run's tools
// do not depend on which member sent it. Each guest grant generation is its
// own class, so revoking one guest never withholds another sender's answer.
func runClass(guest service.GuestTaskFence) string {
	if !guest.Valid() {
		return "member"
	}
	return fmt.Sprintf("guest:%s:%d", uuidString(guest.ShadowUserID), guest.Generation)
}

func runClassFor(inst ResolvedInstallation, identity ResolvedIdentity) string {
	if identity.Kind != SenderGuest {
		return runClass(service.GuestTaskFence{})
	}
	return runClass(guestFence(inst, identity))
}

// guestInvokeChecker applies the agent invocation policy to a channel guest.
// It is optional so adapters without guests compile unchanged; when absent,
// guests are refused.
type guestInvokeChecker interface {
	GuestMayInvokeAgent(ctx context.Context, agentID pgtype.UUID) (bool, error)
}

// guestTaskEnqueuer is separate from the member contract so existing channel
// adapters cannot accidentally use member authorization for a guest.
type guestTaskEnqueuer interface {
	PrepareGuestChatTaskEnqueue(context.Context, pgtype.UUID, service.GuestTaskFence) (service.PreparedChatTaskEnqueue, error)
	EnqueuePreparedGuestChannelChatTaskInTx(context.Context, pgx.Tx, db.ChatSession, service.GuestTaskFence, service.PreparedChatTaskEnqueue) (db.AgentTaskQueue, error)
	EnqueueGuestChannelChatTask(context.Context, db.ChatSession, service.GuestTaskFence, bool, int64, pgtype.UUID, int64) (db.AgentTaskQueue, error)
}

func guestFence(inst ResolvedInstallation, identity ResolvedIdentity) service.GuestTaskFence {
	if identity.Kind != SenderGuest || identity.GrantGeneration <= 0 {
		return service.GuestTaskFence{}
	}
	return service.GuestTaskFence{InstallationID: inst.ID, ShadowUserID: identity.UserID, Generation: identity.GrantGeneration}
}

func guestFenceForPending(inst ResolvedInstallation, pending PendingContext) service.GuestTaskFence {
	if !pending.GuestShadowUserID.Valid || pending.GuestGrantGeneration <= 0 {
		return service.GuestTaskFence{}
	}
	return service.GuestTaskFence{InstallationID: inst.ID, ShadowUserID: pending.GuestShadowUserID, Generation: pending.GuestGrantGeneration}
}

func guestFenceArg(fences []service.GuestTaskFence) service.GuestTaskFence {
	if len(fences) != 0 {
		return fences[0]
	}
	return service.GuestTaskFence{}
}

func (a dbSessionQueries) MarkChatSessionGuestHistory(ctx context.Context, id pgtype.UUID) error {
	return a.q.MarkChatSessionGuestHistory(ctx, id)
}

func (a dbSessionQueries) SetChatSessionChannelSource(ctx context.Context, arg db.SetChatSessionChannelSourceParams) (db.ChatSession, error) {
	return a.q.SetChatSessionChannelSource(ctx, arg)
}

// snapshotChannelSource records the channel a Chat came from, which the
// owner-visible read rules use after the binding is gone.
func (s *ChatSession) snapshotChannelSource(ctx context.Context, qtx SessionQueries, sessionID pgtype.UUID, chatType channel.ChatType) error {
	_, err := qtx.SetChatSessionChannelSource(ctx, db.SetChatSessionChannelSourceParams{
		ID: sessionID, SourceChannelType: textOrNull(string(s.channelType)), SourceChannelChatType: textOrNull(string(chatType)),
	})
	return err
}

// markGuestHistory sets the sticky owner-only fence (see
// MarkChatSessionGuestHistory) in the same transaction as a guest message, so
// no reader can observe guest content before the fence applies. Member
// messages (generation 0) leave it untouched.
func markGuestHistory(ctx context.Context, qtx SessionQueries, sessionID pgtype.UUID, guestGeneration int64) error {
	if guestGeneration <= 0 {
		return nil
	}
	return qtx.MarkChatSessionGuestHistory(ctx, sessionID)
}

// guestSnapshotUser returns the shadow user to fence a context generation on,
// or NULL when the sender is a workspace member.
func guestSnapshotUser(user pgtype.UUID, generation int64) pgtype.UUID {
	if generation <= 0 || !user.Valid {
		return pgtype.UUID{}
	}
	return user
}

func guestSnapshotGeneration(generation int64) pgtype.Int8 {
	return pgtype.Int8{Int64: generation, Valid: generation > 0}
}

func attachmentUploaderType(value string) string {
	if value == "guest" {
		return "guest"
	}
	return "member"
}
