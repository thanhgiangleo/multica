package zalo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

type outboundQueries interface {
	GetAgentTask(context.Context, pgtype.UUID) (db.AgentTaskQueue, error)
	TaskHasChannelIngestedMessages(context.Context, pgtype.UUID) (bool, error)
	GetChannelTaskDelivery(context.Context, pgtype.UUID) (db.ChannelTaskDelivery, error)
	GetChannelInstallation(context.Context, db.GetChannelInstallationParams) (db.ChannelInstallation, error)
	GetChatMessageByTaskAssistant(context.Context, pgtype.UUID) (db.ChatMessage, error)
	SetChatMessageChannelOutboundProvenanceByTask(context.Context, db.SetChatMessageChannelOutboundProvenanceByTaskParams) (int64, error)
	RecordChannelOutboundMessage(context.Context, db.RecordChannelOutboundMessageParams) error
	GetChannelReplyTurn(context.Context, pgtype.UUID) (db.GetChannelReplyTurnRow, error)
	AcquireChannelReplyDelivery(context.Context, db.AcquireChannelReplyDeliveryParams) (db.ChannelReplyDelivery, error)
	GetChannelReplyDelivery(context.Context, pgtype.UUID) (db.ChannelReplyDelivery, error)
	RenewChannelReplyDelivery(context.Context, db.RenewChannelReplyDeliveryParams) (int64, error)
	ReleaseChannelReplyDelivery(context.Context, db.ReleaseChannelReplyDeliveryParams) (int64, error)
	MarkChannelReplyDeliverySending(context.Context, db.MarkChannelReplyDeliverySendingParams) (int64, error)
	RecordChannelReplyDeliveryChunk(context.Context, db.RecordChannelReplyDeliveryChunkParams) (int64, error)
	ResetChannelReplyDeliverySend(context.Context, db.ResetChannelReplyDeliverySendParams) (int64, error)
	MarkChannelReplyDeliverySendUnknown(context.Context, pgtype.UUID) (int64, error)
	SettleChannelReplyDelivery(context.Context, db.SettleChannelReplyDeliveryParams) (int64, error)
	ListPendingChannelReplyTasks(context.Context, db.ListPendingChannelReplyTasksParams) ([]pgtype.UUID, error)
}

const (
	replyLeaseTTL      = 30 * time.Second
	replyCallTimeout   = 20 * time.Second
	replyRecordTimeout = 5 * time.Second
	recoverInterval    = time.Minute
	recoverGrace       = 30 * time.Second
	recoverWindow      = 24 * time.Hour
	recoverBatch       = 50
	failureNotice      = "The agent run failed. Please try again."
)

// errReplySettled reports that sendChunk ended the turn; the caller stops.
var errReplySettled = errors.New("zalo: reply settled")

// Events are latency hints. The database sweep recovers lost hints after restart or overload.
type Outbound struct {
	q             outboundQueries
	decrypt       Decrypter
	apiBase       string
	client        *http.Client
	logger        *slog.Logger
	queue         chan pgtype.UUID
	recoverOffset int32 // worker-owned: advance past persistently refused older tasks
	done          chan struct{}
	once          sync.Once
	guest         guestActivity
}

type guestActivity interface {
	Active(context.Context, pgtype.UUID, pgtype.UUID, int64) (bool, error)
}

func NewOutbound(q outboundQueries, decrypt Decrypter, apiBase string, client *http.Client, logger *slog.Logger, guests ...*GuestService) *Outbound {
	if logger == nil {
		logger = slog.Default()
	}
	o := &Outbound{q: q, decrypt: decrypt, apiBase: apiBase, client: client, logger: logger, queue: make(chan pgtype.UUID, 128), done: make(chan struct{})}
	if len(guests) > 0 && guests[0] != nil {
		o.guest = guests[0]
	}
	return o
}
func (o *Outbound) Register(bus *events.Bus) {
	bus.Subscribe(protocol.EventChatDone, o.trigger)
	bus.Subscribe(protocol.EventTaskCancelled, o.trigger)
	bus.Subscribe(protocol.EventTaskFailed, func(e events.Event) {
		if p, ok := e.Payload.(map[string]any); ok && p["retry_pending"] == true {
			return
		}
		o.trigger(e)
	})
}
func (o *Outbound) trigger(e events.Event) {
	id, ok := outboundTaskID(e)
	if !ok {
		return
	}
	select {
	case o.queue <- id:
	default:
		o.logger.Warn("zalo: reply trigger queue full; recovery will rescan", "task_id", util.UUIDToString(id))
	}
}
func (o *Outbound) Start(ctx context.Context) {
	o.once.Do(func() {
		go func() {
			defer close(o.done)
			ticker := time.NewTicker(recoverInterval)
			defer ticker.Stop()
			o.recoverPending(ctx)
			for {
				select {
				case <-ctx.Done():
					return
				case id := <-o.queue:
					if err := o.deliverTask(ctx, id); err != nil && ctx.Err() == nil {
						o.logger.WarnContext(ctx, "zalo: reply deferred", "task_id", util.UUIDToString(id), "error", err)
					}
				case <-ticker.C:
					o.recoverPending(ctx)
				}
			}
		}()
	})
}
func (o *Outbound) WaitWithTimeout(timeout time.Duration) bool {
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-o.done:
		return true
	case <-t.C:
		return false
	}
}
func (o *Outbound) recoverPending(ctx context.Context) {
	ids, err := o.pendingBatch(ctx)
	if err != nil {
		if ctx.Err() == nil {
			o.logger.WarnContext(ctx, "zalo: reply recovery failed", "error", err)
		}
		return
	}
	for _, id := range ids {
		if ctx.Err() != nil {
			return
		}
		if err := o.deliverTask(ctx, id); err != nil {
			o.logger.WarnContext(ctx, "zalo: recovered reply deferred", "task_id", util.UUIDToString(id), "error", err)
		}
	}
}

// The existing query returns a prefix, not an offset. Widen that prefix on
// each sweep and process only its next batch; this prevents a permanently
// refused old batch from starving newer completed replies. Reset on reaching
// the end so deferred old replies are retried. The 24-hour window bounds the
// set; a very large backlog is logged instead of requesting unbounded memory.
func (o *Outbound) pendingBatch(ctx context.Context) ([]pgtype.UUID, error) {
	const maxRecoverPrefix = 10000
	limit := o.recoverOffset + recoverBatch
	if limit > maxRecoverPrefix {
		o.logger.WarnContext(ctx, "zalo: recovery backlog exceeded bounded sweep", "limit", maxRecoverPrefix)
		o.recoverOffset = 0
		limit = recoverBatch
	}
	ids, err := o.q.ListPendingChannelReplyTasks(ctx, db.ListPendingChannelReplyTasksParams{
		WindowSeconds: recoverWindow.Seconds(), GraceSeconds: recoverGrace.Seconds(), ChannelType: string(TypeZalo), RowLimit: limit,
	})
	if err != nil {
		return nil, err
	}
	if int32(len(ids)) <= o.recoverOffset {
		o.recoverOffset = 0
		return ids[:min(len(ids), recoverBatch)], nil
	}
	start := o.recoverOffset
	if int32(len(ids)) < limit {
		o.recoverOffset = 0
	} else {
		o.recoverOffset = limit
	}
	return ids[start:], nil
}

func (o *Outbound) recordContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), replyRecordTimeout)
}
func (o *Outbound) turnFor(ctx context.Context, id pgtype.UUID) (pgtype.UUID, int32, error) {
	row, err := o.q.GetChannelReplyTurn(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return id, 0, nil
	}
	if err != nil {
		return pgtype.UUID{}, 0, err
	}
	return row.TurnID, row.AttemptDepth, nil
}
func (o *Outbound) acquire(ctx context.Context, turn pgtype.UUID, depth int32, id pgtype.UUID, d db.ChannelTaskDelivery) (db.ChannelReplyDelivery, pgtype.UUID, bool, error) {
	token := pgtype.UUID{Bytes: uuid.New(), Valid: true}
	row, err := o.q.AcquireChannelReplyDelivery(ctx, db.AcquireChannelReplyDeliveryParams{
		TurnID: turn, TaskID: id, AttemptDepth: depth, BindingID: d.BindingID, InstallationID: d.InstallationID,
		ChannelType: string(TypeZalo), ChatID: d.ChannelChatID, Phase: "terminal", OwnerToken: token, LeaseSeconds: replyLeaseTTL.Seconds(),
	})
	if err == nil {
		return row, token, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return row, token, false, err
	}
	previous, err := o.q.GetChannelReplyDelivery(ctx, turn)
	if err != nil {
		return row, token, false, err
	}
	if previous.Phase == "settled" || previous.AttemptDepth > depth {
		return row, token, false, nil
	}
	return row, token, false, errors.New("zalo: reply lease busy")
}
func (o *Outbound) release(ctx context.Context, turn, token pgtype.UUID) {
	rctx, cancel := o.recordContext(ctx)
	defer cancel()
	if _, err := o.q.ReleaseChannelReplyDelivery(rctx, db.ReleaseChannelReplyDeliveryParams{TurnID: turn, OwnerToken: token}); err != nil {
		o.logger.WarnContext(ctx, "zalo: release reply lease failed", "error", err)
	}
}
func (o *Outbound) settle(ctx context.Context, turn, token pgtype.UUID, reason string) error {
	rctx, cancel := o.recordContext(ctx)
	defer cancel()
	rows, err := o.q.SettleChannelReplyDelivery(rctx, db.SettleChannelReplyDeliveryParams{TurnID: turn, OwnerToken: token, SettledReason: reason})
	if err != nil {
		return err
	}
	if rows != 1 {
		return errors.New("zalo: reply lease lost during settlement")
	}
	return nil
}

// Unknown outcomes require manual review, not another automatic send. Settle
// after preserving send_state=unknown so the recovery set cannot be starved by
// old ambiguous deliveries; the row remains available for operator inspection.
func (o *Outbound) unknown(ctx context.Context, turn, token pgtype.UUID) error {
	rctx, cancel := o.recordContext(ctx)
	rows, err := o.q.MarkChannelReplyDeliverySendUnknown(rctx, turn)
	cancel()
	if err != nil {
		return err
	}
	if rows != 1 {
		return errors.New("zalo: reply was not in flight when marking unknown")
	}
	return o.settle(ctx, turn, token, "delivery_unknown")
}

// deliverTask uses a turn lease as the idempotency boundary. A send without a
// known outcome remains unknown for manual review: Zalo has no idempotency key.
func (o *Outbound) deliverTask(ctx context.Context, id pgtype.UUID) error {
	d, err := o.q.GetChannelTaskDelivery(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if d.ChannelType != string(TypeZalo) {
		return nil
	}
	task, err := o.q.GetAgentTask(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if task.Status != "completed" && task.Status != "failed" && task.Status != "cancelled" {
		return nil
	}
	turn, depth, err := o.turnFor(ctx, id)
	if err != nil {
		return err
	}
	ingested, err := engine.TaskInputIsChannelIngested(ctx, o.q, task)
	if err != nil {
		return err
	}
	row, token, owned, err := o.acquire(ctx, turn, depth, id, d)
	if err != nil || !owned {
		return err
	}
	defer o.release(ctx, turn, token)
	if row.SendState == "in_flight" || row.SendState == "unknown" {
		var err error
		if row.SendState == "in_flight" {
			err = o.unknown(ctx, turn, token)
		} else {
			err = o.settle(ctx, turn, token, "delivery_unknown")
		}
		if err != nil {
			return err
		}
		o.logger.WarnContext(ctx, "zalo: reply delivery unknown; manual review required", "task_id", util.UUIDToString(id))
		return nil
	}
	// A revoked or re-paired guest's turn is never sent. The generation fence
	// means it cannot become active again, so settle it like Telegram does
	// instead of leaving it for the recovery loop. A lookup error defers.
	active, err := o.guestDeliveryActive(ctx, d)
	if err != nil {
		return err
	}
	if !active {
		return o.settle(ctx, turn, token, "guest_grant_inactive")
	}
	// Cancellation has no final answer. Like Telegram, keep any chunk the user
	// already saw and send no synthetic notice; settling closes the turn.
	if task.Status == "cancelled" {
		return o.settle(ctx, turn, token, "cancelled")
	}
	if !ingested {
		return o.settle(ctx, turn, token, "not_channel_ingested")
	}
	inst, err := o.q.GetChannelInstallation(ctx, db.GetChannelInstallationParams{ID: d.InstallationID, ChannelType: string(TypeZalo)})
	if errors.Is(err, pgx.ErrNoRows) {
		return o.settle(ctx, turn, token, "installation_missing")
	}
	if err != nil {
		return err
	}
	if inst.Status != "active" {
		return o.settle(ctx, turn, token, "installation_inactive")
	}
	creds, err := decodeCredentials(inst.Config, o.decrypt)
	if err != nil {
		return fmt.Errorf("decode Zalo installation: %w", err)
	}
	text := failureNotice
	var ids []string
	if task.Status == "completed" {
		msg, msgErr := o.q.GetChatMessageByTaskAssistant(ctx, id)
		if errors.Is(msgErr, pgx.ErrNoRows) {
			return o.settle(ctx, turn, token, "empty")
		}
		if msgErr != nil {
			return msgErr
		}
		if msg.MessageKind == protocol.ChatMessageKindNoResponse {
			return o.settle(ctx, turn, token, "no_response")
		}
		text = msg.Content
		ids = append(ids, msg.ChannelOutboundMessageIds...)
	}
	chunks := splitMessage(text, maxMessageRunes)
	if len(chunks) == 0 {
		return o.settle(ctx, turn, token, "empty")
	}
	if int(row.ChunksSent) > len(chunks) {
		return errors.New("zalo: recorded chunk count exceeds reply")
	}
	if task.Status == "completed" && len(ids) < int(row.ChunksSent) {
		o.logger.WarnContext(ctx, "zalo: reply provenance incomplete; manual review required", "task_id", util.UUIDToString(id))
		return o.settle(ctx, turn, token, "provenance_incomplete")
	}
	for i := int(row.ChunksSent); i < len(chunks); i++ {
		if err := o.sendChunk(ctx, turn, token, id, d, installCredentialGeneration(inst.Config), creds.BotToken, chunks[i], int32(i+1), ids, task.Status == "failed"); err != nil {
			if errors.Is(err, errReplySettled) {
				o.logger.WarnContext(ctx, "zalo: reply settled before completion", "task_id", util.UUIDToString(id))
				return nil
			}
			return err
		}
		if task.Status == "completed" {
			msg, err := o.q.GetChatMessageByTaskAssistant(ctx, id)
			if err != nil {
				return err
			}
			ids = append(ids[:0], msg.ChannelOutboundMessageIds...)
		}
	}
	return o.settle(ctx, turn, token, "delivered")
}

// sendChunk publishes in_flight before the provider call. Record the outbound
// identity before marking the chunk known; a crash between these writes leaves
// in_flight, preventing an unsafe automatic resend.
func (o *Outbound) sendChunk(ctx context.Context, turn, token, id pgtype.UUID, d db.ChannelTaskDelivery, generation, botToken, text string, ordinal int32, prior []string, failure bool) error {
	// Fence every chunk against a revoke or re-install committed since the
	// credentials were read: never start a send with a superseded bot.
	if reason, err := o.staleReason(ctx, id, d, generation); err != nil {
		return err
	} else if reason != "" {
		if err := o.settle(ctx, turn, token, reason); err != nil {
			return err
		}
		return errReplySettled
	}
	rctx, cancel := o.recordContext(ctx)
	rows, err := o.q.RenewChannelReplyDelivery(rctx, db.RenewChannelReplyDeliveryParams{LeaseSeconds: replyLeaseTTL.Seconds(), TurnID: turn, OwnerToken: token})
	if err == nil && rows == 1 {
		rows, err = o.q.MarkChannelReplyDeliverySending(rctx, db.MarkChannelReplyDeliverySendingParams{TurnID: turn, OwnerToken: token})
	}
	cancel()
	if err != nil {
		return err
	}
	if rows != 1 {
		return errors.New("zalo: reply lease lost before send")
	}
	// Check again immediately before the provider call: a re-pair after the
	// lease was marked sending must not deliver an earlier generation's reply.
	if active, err := o.guestDeliveryActive(ctx, d); err != nil || !active {
		if err != nil {
			// No provider call was made, so the chunk is provably unsent: put
			// the turn back to its pre-send state for a later retry instead of
			// marking it unknown, which would settle it as delivery_unknown
			// and lose the reply.
			rctx, cancel := o.recordContext(ctx)
			rows, resetErr := o.q.ResetChannelReplyDeliverySend(rctx, db.ResetChannelReplyDeliverySendParams{TurnID: turn, OwnerToken: token})
			cancel()
			if resetErr != nil {
				return errors.Join(err, resetErr)
			}
			if rows != 1 {
				return errors.Join(err, errors.New("zalo: reply lease lost after guest grant check failure"))
			}
			return fmt.Errorf("zalo: guest grant check before send: %w", err)
		}
		if err := o.settle(ctx, turn, token, "guest_grant_inactive"); err != nil {
			return err
		}
		return errReplySettled
	}
	callCtx, callCancel := context.WithTimeout(ctx, replyCallTimeout)
	var sent sentMessage
	err = newBotAPI(o.apiBase, botToken, o.client).call(callCtx, "sendMessage", map[string]any{"chat_id": d.ChannelChatID, "text": text}, &sent)
	callCancel()
	if err != nil {
		var apiErr *apiError
		if errors.As(err, &apiErr) || errors.Is(err, ErrConflict) {
			rctx, cancel := o.recordContext(ctx)
			rows, resetErr := o.q.ResetChannelReplyDeliverySend(rctx, db.ResetChannelReplyDeliverySendParams{TurnID: turn, OwnerToken: token})
			cancel()
			if resetErr != nil {
				return errors.Join(err, resetErr)
			}
			if rows != 1 {
				return errors.Join(err, errors.New("zalo: reply lease lost after provider refusal"))
			}
			if errors.As(err, &apiErr) && apiErr.Code >= 400 && apiErr.Code < 500 &&
				apiErr.Code != http.StatusRequestTimeout && apiErr.Code != http.StatusTooManyRequests && apiErr.Code != http.StatusConflict {
				if err := o.settle(ctx, turn, token, "provider_refused"); err != nil {
					return err
				}
				return errReplySettled
			}
			return fmt.Errorf("zalo: provider refused reply: %w", err)
		}
		// A network failure or malformed response does not prove Zalo refused.
		return errors.Join(err, o.unknown(ctx, turn, token))
	}
	if sent.MessageID == "" {
		return errors.Join(errors.New("zalo: send result lacks message id"), o.unknown(ctx, turn, token))
	}
	messageID := string(sent.MessageID)
	if !failure {
		ids := append(append([]string(nil), prior...), messageID)
		if err := o.recordProvenance(ctx, d, id, ids, messageID); err != nil {
			return errors.Join(err, o.unknown(ctx, turn, token))
		}
	} else if err := o.recordOutboundMessage(ctx, d, id, messageID); err != nil {
		return errors.Join(err, o.unknown(ctx, turn, token))
	}
	rctx, cancel = o.recordContext(ctx)
	rows, err = o.q.RecordChannelReplyDeliveryChunk(rctx, db.RecordChannelReplyDeliveryChunkParams{MessageID: messageID, ChunksSent: ordinal, TurnID: turn, OwnerToken: token})
	cancel()
	if err != nil || rows != 1 {
		return errors.Join(err, errors.New("zalo: could not record sent chunk"), o.unknown(ctx, turn, token))
	}
	return nil
}

// staleReason reports why a delivery may no longer send, or "" when the
// installation and route it was read from are still current. It narrows the
// window to sends started after a revoke or re-install commits; an HTTP call
// already in flight at that moment can still land.
func (o *Outbound) staleReason(ctx context.Context, id pgtype.UUID, d db.ChannelTaskDelivery, generation string) (string, error) {
	active, err := o.guestDeliveryActive(ctx, d)
	if err != nil {
		return "", err
	}
	if !active {
		return "guest_grant_inactive", nil
	}
	inst, err := o.q.GetChannelInstallation(ctx, db.GetChannelInstallationParams{ID: d.InstallationID, ChannelType: string(TypeZalo)})
	if errors.Is(err, pgx.ErrNoRows) {
		return "installation_missing", nil
	}
	if err != nil {
		return "", err
	}
	if inst.Status != "active" {
		return "installation_inactive", nil
	}
	if installCredentialGeneration(inst.Config) != generation {
		return "installation_changed", nil
	}
	current, err := o.q.GetChannelTaskDelivery(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "route_cleared", nil
	}
	if err != nil {
		return "", err
	}
	if current.InstallationID != d.InstallationID || current.ChannelChatID != d.ChannelChatID {
		return "route_changed", nil
	}
	task, err := o.q.GetAgentTask(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "task_missing", nil
	}
	if err != nil {
		return "", err
	}
	if task.Status == "cancelled" {
		return "cancelled", nil
	}
	return "", nil
}

// guestDeliveryActive rejects partial fences and old pairing generations.
// An alternate query source without grant access cannot send guest replies.
func (o *Outbound) guestDeliveryActive(ctx context.Context, d db.ChannelTaskDelivery) (bool, error) {
	if !d.GuestShadowUserID.Valid && !d.GuestGrantGeneration.Valid {
		return true, nil
	}
	if !d.GuestShadowUserID.Valid || !d.GuestGrantGeneration.Valid || d.GuestGrantGeneration.Int64 <= 0 || o.guest == nil {
		return false, nil
	}
	return o.guest.Active(ctx, d.InstallationID, d.GuestShadowUserID, d.GuestGrantGeneration.Int64)
}

func (o *Outbound) recordProvenance(ctx context.Context, d db.ChannelTaskDelivery, id pgtype.UUID, ids []string, messageID string) error {
	rctx, cancel := o.recordContext(ctx)
	defer cancel()
	rows, err := o.q.SetChatMessageChannelOutboundProvenanceByTask(rctx, db.SetChatMessageChannelOutboundProvenanceByTaskParams{
		ChannelType: pgtype.Text{String: string(TypeZalo), Valid: true}, InstallationID: d.InstallationID,
		ChannelChatID: pgtype.Text{String: d.ChannelChatID, Valid: true}, MessageIds: ids, TaskID: id,
	})
	if err != nil {
		return err
	}
	if rows != 1 {
		return fmt.Errorf("outbound provenance updated %d rows, expected 1", rows)
	}
	return o.q.RecordChannelOutboundMessage(rctx, db.RecordChannelOutboundMessageParams{
		OutboundInstallationID: d.InstallationID, OutboundChannelType: d.ChannelType, OutboundMessageID: messageID,
		OutboundBindingID: d.BindingID, OutboundRouteRevision: d.RouteRevision, OutboundTaskID: id, OutboundKind: "task_reply",
	})
}

func (o *Outbound) recordOutboundMessage(ctx context.Context, d db.ChannelTaskDelivery, id pgtype.UUID, messageID string) error {
	rctx, cancel := o.recordContext(ctx)
	defer cancel()
	return o.q.RecordChannelOutboundMessage(rctx, db.RecordChannelOutboundMessageParams{
		OutboundInstallationID: d.InstallationID, OutboundChannelType: d.ChannelType, OutboundMessageID: messageID,
		OutboundBindingID: d.BindingID, OutboundRouteRevision: d.RouteRevision, OutboundTaskID: id, OutboundKind: "task_reply",
	})
}
func outboundTaskID(e events.Event) (pgtype.UUID, bool) {
	raw := e.TaskID
	if raw == "" {
		switch p := e.Payload.(type) {
		case protocol.ChatDonePayload:
			raw = p.TaskID
		case map[string]any:
			raw, _ = p["task_id"].(string)
		}
	}
	id, err := util.ParseUUID(raw)
	return id, err == nil && id.Valid
}
