package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/attribution"
	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/zbs/credential"
	"github.com/multica-ai/multica/server/internal/zbs/guestpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// GuestTaskFence identifies one immutable channel guest admission. Re-pairing keeps
// the shadow UUID but changes Generation, so neither queued work nor retries
// may use a later grant.
type GuestTaskFence struct {
	InstallationID pgtype.UUID
	ShadowUserID   pgtype.UUID
	Generation     int64
}

func (f GuestTaskFence) Valid() bool {
	return f.InstallationID.Valid && f.ShadowUserID.Valid && f.Generation > 0
}

var ErrGuestGrantInactive = errors.New("channel guest grant inactive")

// ErrGuestAgentNotShared refuses a guest run for an agent whose invocation
// policy no longer admits guests (see GuestMayInvokeAgent). The engine checks
// the policy when a message arrives; enqueue re-checks it because the run
// starts only after the debounce window.
var ErrGuestAgentNotShared = errors.New("agent invocation policy does not admit channel guests")

// GuestTaskFenceActive checks a specific grant generation before detached work.
func (s *TaskService) GuestTaskFenceActive(ctx context.Context, fence GuestTaskFence) (bool, error) {
	if !fence.Valid() {
		return false, nil
	}
	return checkChannelGuestGrant(ctx, s.Queries, fence)
}

func checkChannelGuestGrant(ctx context.Context, q *db.Queries, fence GuestTaskFence) (bool, error) {
	if !fence.Valid() {
		return false, nil
	}
	channelType, err := q.GetGuestInstallationChannel(ctx, fence.InstallationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return guestpolicy.CheckGrant(ctx, q, channelType, guestpolicy.Grant(fence))
}

func lockChannelGuestGrant(ctx context.Context, q *db.Queries, fence GuestTaskFence) (bool, error) {
	channelType, err := q.GetGuestInstallationChannel(ctx, fence.InstallationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	generation, found, err := guestpolicy.LockGrant(ctx, q, channelType, guestpolicy.Grant(fence))
	return found && generation == fence.Generation, err
}

// GuestTaskDeliveryActive checks the fence snapshotted on a channel delivery.
// Member and first-party tasks have no guest fence and return true. A partial
// fence or a database error is never treated as a member task.
func GuestTaskDeliveryActive(ctx context.Context, q *db.Queries, delivery db.ChannelTaskDelivery) (bool, error) {
	if !delivery.GuestShadowUserID.Valid && !delivery.GuestGrantGeneration.Valid {
		return true, nil
	}
	if !delivery.GuestShadowUserID.Valid || !delivery.GuestGrantGeneration.Valid {
		return false, nil
	}
	channelType, err := q.GetGuestInstallationChannel(ctx, delivery.InstallationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if channelType != delivery.ChannelType {
		return false, nil
	}
	return checkChannelGuestGrant(ctx, q, GuestTaskFence{
		InstallationID: delivery.InstallationID, ShadowUserID: delivery.GuestShadowUserID,
		Generation: delivery.GuestGrantGeneration.Int64,
	})
}

// requireGuestInvocation maps GuestMayInvokeAgent to an enqueue error.
func requireGuestInvocation(ctx context.Context, q invocationTargetLister, agent db.Agent) error {
	allowed, err := GuestMayInvokeAgent(ctx, q, agent)
	if err != nil {
		return fmt.Errorf("check guest invocation policy: %w", err)
	}
	if !allowed {
		return ErrGuestAgentNotShared
	}
	return nil
}

// GuestMayInvokeAgent reports whether a channel guest may trigger runs for
// agentID under the agent's invocation policy (see the package function).
func (s *TaskService) GuestMayInvokeAgent(ctx context.Context, agentID pgtype.UUID) (bool, error) {
	agent, err := s.Queries.GetAgent(ctx, agentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("load agent: %w", err)
	}
	return GuestMayInvokeAgent(ctx, s.Queries, agent)
}

// PrepareGuestChatTaskEnqueue uses the shadow as originator and accountable
// user, but never loads the owner's or installer's personal MCP connections.
func (s *TaskService) PrepareGuestChatTaskEnqueue(ctx context.Context, agentID pgtype.UUID, fence GuestTaskFence) (PreparedChatTaskEnqueue, error) {
	if !fence.Valid() {
		return PreparedChatTaskEnqueue{}, ErrGuestGrantInactive
	}
	active, err := checkChannelGuestGrant(ctx, s.Queries, fence)
	if err != nil {
		return PreparedChatTaskEnqueue{}, fmt.Errorf("check guest grant: %w", err)
	}
	if !active {
		return PreparedChatTaskEnqueue{}, ErrGuestGrantInactive
	}
	channelType, err := s.Queries.GetGuestInstallationChannel(ctx, fence.InstallationID)
	if err != nil {
		return PreparedChatTaskEnqueue{}, fmt.Errorf("load guest installation channel: %w", err)
	}
	inst, err := s.Queries.GetChannelInstallation(ctx, db.GetChannelInstallationParams{ID: fence.InstallationID, ChannelType: channelType})
	if err != nil {
		return PreparedChatTaskEnqueue{}, fmt.Errorf("load guest installation: %w", err)
	}
	if inst.AgentID != agentID {
		return PreparedChatTaskEnqueue{}, ErrGuestGrantInactive
	}
	agent, err := s.Queries.GetAgent(ctx, agentID)
	if err != nil {
		return PreparedChatTaskEnqueue{}, fmt.Errorf("load guest agent: %w", err)
	}
	if agent.WorkspaceID != inst.WorkspaceID || agent.ArchivedAt.Valid {
		return PreparedChatTaskEnqueue{}, ErrGuestGrantInactive
	}
	if err := requireGuestInvocation(ctx, s.Queries, agent); err != nil {
		return PreparedChatTaskEnqueue{}, err
	}
	if !agent.RuntimeID.Valid {
		return PreparedChatTaskEnqueue{}, ErrChatTaskAgentNoRuntime
	}
	source, _, evidence, _ := attributionCreateParams(attribution.DirectHumanRun(fence.ShadowUserID, attribution.EvidenceChat, pgtype.UUID{}))
	return PreparedChatTaskEnqueue{
		accountableUser: fence.ShadowUserID, attrSource: source, attrEvidenceKind: evidence,
		guestFence: fence, // runtimeOverlay intentionally empty: no personal MCP.
	}, nil
}

// EnqueueGuestChannelChatTask fences the grant in the same transaction that
// creates the task and snapshots its Telegram reply route.
func (s *TaskService) EnqueueGuestChannelChatTask(
	ctx context.Context, chatSession db.ChatSession, fence GuestTaskFence,
	forceFreshSession bool, contextRevision int64, bindingID pgtype.UUID, routeRevision int64,
) (db.AgentTaskQueue, error) {
	if contextRevision <= 0 {
		return db.AgentTaskQueue{}, errors.New("guest channel task requires a context revision")
	}
	prepared, err := s.PrepareGuestChatTaskEnqueue(ctx, chatSession.AgentID, fence)
	if err != nil {
		return db.AgentTaskQueue{}, err
	}
	if s.TxStarter == nil {
		return db.AgentTaskQueue{}, errors.New("guest task enqueue: transaction starter is required")
	}
	tx, err := s.TxStarter.Begin(ctx)
	if err != nil {
		return db.AgentTaskQueue{}, fmt.Errorf("begin guest chat task enqueue: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	task, err := s.enqueueChatTaskTx(ctx, s.Queries.WithTx(tx), chatSession, fence.ShadowUserID,
		forceFreshSession, contextRevision, true, bindingID, routeRevision, prepared)
	if err != nil {
		return db.AgentTaskQueue{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return db.AgentTaskQueue{}, fmt.Errorf("commit guest chat task enqueue: %w", err)
	}
	s.FinalizeChatTaskEnqueue(ctx, task)
	return task, nil
}

// EnqueuePreparedGuestChannelChatTaskInTx is the first /new turn's transactional
// enqueue. Call PrepareGuestChatTaskEnqueue before route-rotation locks.
func (s *TaskService) EnqueuePreparedGuestChannelChatTaskInTx(
	ctx context.Context, tx pgx.Tx, session db.ChatSession, fence GuestTaskFence, prepared PreparedChatTaskEnqueue,
) (db.AgentTaskQueue, error) {
	if !fence.Valid() || prepared.guestFence != fence {
		return db.AgentTaskQueue{}, ErrGuestGrantInactive
	}
	return s.enqueueChatTaskTx(ctx, s.Queries.WithTx(tx), session, fence.ShadowUserID,
		false, 1, true, pgtype.UUID{}, 0, prepared)
}

// originatorMayUseOverlay guards the runtime MCP overlay. The overlay projects
// the agent owner's connected apps. A guest-originated task must never borrow
// them, and retry, delegation and wakeup chains inherit the guest originator,
// so the guard runs for every overlay. Fail closed when the originator cannot
// be checked.
func (s *TaskService) originatorMayUseOverlay(ctx context.Context, qtx *db.Queries, originatorUserID pgtype.UUID, agent db.Agent) bool {
	if !originatorUserID.Valid {
		return true
	}
	// Callers holding a transaction pass it: taking a second pool connection
	// there deadlocks once the pool is exhausted.
	if qtx == nil {
		qtx = s.Queries
	}
	if qtx == nil {
		// Only unit-test wiring constructs a service without a DB. The seal
		// below still refuses to persist plaintext, so do not drop the overlay
		// just because the shadow verdict is uncheckable here.
		return true
	}
	originator, err := qtx.GetUser(ctx, originatorUserID)
	if err != nil {
		slog.Warn("runtime mcp overlay: load originator failed; task will run without composio overlay",
			"originator_user_id", util.UUIDToString(originatorUserID),
			"agent_id", util.UUIDToString(agent.ID),
			"error", err,
		)
		return false
	}
	return credential.HumanAccount(originator.IsShadow)
}

// lockGuestEnqueue fences a guest enqueue before the chat session lock. The
// grant lock serializes enqueue with revoke and re-pair. A prepared snapshot
// from an earlier generation is never reused. Member enqueues pass through.
func lockGuestEnqueue(ctx context.Context, qtx *db.Queries, prepared PreparedChatTaskEnqueue, requireDelivery bool, initiatorUserID pgtype.UUID) error {
	if !prepared.guestFence.Valid() {
		return nil
	}
	if !requireDelivery || prepared.guestFence.ShadowUserID != initiatorUserID ||
		prepared.accountableUser != initiatorUserID {
		return ErrGuestGrantInactive
	}
	active, err := lockChannelGuestGrant(ctx, qtx, prepared.guestFence)
	if err != nil {
		return fmt.Errorf("lock guest grant for enqueue: %w", err)
	}
	if !active {
		return ErrGuestGrantInactive
	}
	return nil
}

// recheckGuestEnqueue re-reads the guest installation and invocation policy
// under the agent lock: either may have changed since
// PrepareGuestChatTaskEnqueue. Member enqueues pass through.
func recheckGuestEnqueue(ctx context.Context, qtx *db.Queries, prepared PreparedChatTaskEnqueue, agent db.Agent) error {
	if !prepared.guestFence.Valid() {
		return nil
	}
	channelType, err := qtx.GetGuestInstallationChannel(ctx, prepared.guestFence.InstallationID)
	if err != nil {
		return ErrGuestGrantInactive
	}
	inst, err := qtx.GetChannelInstallation(ctx, db.GetChannelInstallationParams{ID: prepared.guestFence.InstallationID, ChannelType: channelType})
	if err != nil || inst.AgentID != agent.ID || inst.WorkspaceID != agent.WorkspaceID || inst.Status != "active" {
		return ErrGuestGrantInactive
	}
	return requireGuestInvocation(ctx, qtx, agent)
}

// snapshotGuestDeliveryFence records the admitting grant generation on the
// task's channel delivery so claim and outbound can re-check it. Member
// enqueues pass through.
func snapshotGuestDeliveryFence(ctx context.Context, qtx *db.Queries, prepared PreparedChatTaskEnqueue, taskID, initiatorUserID pgtype.UUID) error {
	if !prepared.guestFence.Valid() {
		return nil
	}
	if err := qtx.SetChannelTaskDeliveryGuestFence(ctx, db.SetChannelTaskDeliveryGuestFenceParams{
		TaskID: taskID, GuestShadowUserID: initiatorUserID,
		GuestGrantGeneration: pgtype.Int8{Int64: prepared.guestFence.Generation, Valid: true},
	}); err != nil {
		return fmt.Errorf("snapshot guest generation: %w", err)
	}
	return nil
}

// invocationTargetLister is the one query GuestMayInvokeAgent needs, so the
// channel guest services can call it with their transaction-bound queries.
type invocationTargetLister interface {
	ListAgentInvocationTargets(ctx context.Context, agentID pgtype.UUID) ([]db.AgentInvocationTarget, error)
}

// GuestMayInvokeAgent applies the agent invocation policy to a channel guest,
// treating the guest as an ordinary workspace member: never the owner and
// never a listed member target. A guest may therefore invoke only an agent
// that is public_to its own whole workspace; private agents and agents shared
// with selected members refuse guests. (false, err) means the policy could not
// be read and must not be reported as a denial.
func GuestMayInvokeAgent(ctx context.Context, queries invocationTargetLister, agent db.Agent) (bool, error) {
	if agent.PermissionMode != "public_to" {
		return false, nil
	}
	targets, err := queries.ListAgentInvocationTargets(ctx, agent.ID)
	if err != nil {
		return false, fmt.Errorf("list agent invocation targets: %w", err)
	}
	for _, t := range targets {
		if t.TargetType == "workspace" && t.TargetID == agent.WorkspaceID {
			return true, nil
		}
	}
	return false, nil
}
