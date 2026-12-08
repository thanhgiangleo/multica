package zalo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/events"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/protocol"
)

// fakeDeliveryDB embeds unused methods and models one durable turn in memory.
type fakeDeliveryDB struct {
	outboundQueries
	task                                 db.AgentTaskQueue
	delivery                             db.ChannelTaskDelivery
	installation                         db.ChannelInstallation
	message                              db.ChatMessage
	turn                                 db.ChannelReplyDelivery
	exists                               bool
	missingAssistant                     bool
	pending                              []pgtype.UUID
	recorded                             []string
	unknowns, settlements, resets, sends int
}

func testUUID() pgtype.UUID { return pgtype.UUID{Bytes: uuid.New(), Valid: true} }
func (f *fakeDeliveryDB) GetAgentTask(_ context.Context, _ pgtype.UUID) (db.AgentTaskQueue, error) {
	return f.task, nil
}
func (f *fakeDeliveryDB) GetChannelTaskDelivery(_ context.Context, _ pgtype.UUID) (db.ChannelTaskDelivery, error) {
	return f.delivery, nil
}
func (f *fakeDeliveryDB) GetChannelInstallation(_ context.Context, _ db.GetChannelInstallationParams) (db.ChannelInstallation, error) {
	return f.installation, nil
}
func (f *fakeDeliveryDB) GetChatMessageByTaskAssistant(_ context.Context, _ pgtype.UUID) (db.ChatMessage, error) {
	if f.missingAssistant {
		return db.ChatMessage{}, pgx.ErrNoRows
	}
	return f.message, nil
}
func (f *fakeDeliveryDB) GetChannelReplyTurn(_ context.Context, _ pgtype.UUID) (db.GetChannelReplyTurnRow, error) {
	return db.GetChannelReplyTurnRow{}, pgx.ErrNoRows
}
func (f *fakeDeliveryDB) GetChannelReplyDelivery(_ context.Context, _ pgtype.UUID) (db.ChannelReplyDelivery, error) {
	return f.turn, nil
}
func (f *fakeDeliveryDB) AcquireChannelReplyDelivery(_ context.Context, a db.AcquireChannelReplyDeliveryParams) (db.ChannelReplyDelivery, error) {
	if f.exists && (f.turn.Phase == "settled" || f.turn.OwnerToken.Valid) {
		return db.ChannelReplyDelivery{}, pgx.ErrNoRows
	}
	f.exists = true
	f.turn.TurnID = a.TurnID
	f.turn.TaskID = a.TaskID
	f.turn.OwnerToken = a.OwnerToken
	f.turn.Phase = a.Phase
	return f.turn, nil
}
func (f *fakeDeliveryDB) RenewChannelReplyDelivery(_ context.Context, a db.RenewChannelReplyDeliveryParams) (int64, error) {
	if f.turn.OwnerToken != a.OwnerToken {
		return 0, nil
	}
	return 1, nil
}
func (f *fakeDeliveryDB) ReleaseChannelReplyDelivery(_ context.Context, a db.ReleaseChannelReplyDeliveryParams) (int64, error) {
	if f.turn.OwnerToken != a.OwnerToken {
		return 0, nil
	}
	f.turn.OwnerToken = pgtype.UUID{}
	return 1, nil
}
func (f *fakeDeliveryDB) MarkChannelReplyDeliverySending(_ context.Context, a db.MarkChannelReplyDeliverySendingParams) (int64, error) {
	if f.turn.OwnerToken != a.OwnerToken || f.turn.SendState == "unknown" || f.turn.SendState == "in_flight" {
		return 0, nil
	}
	f.turn.SendState = "in_flight"
	return 1, nil
}
func (f *fakeDeliveryDB) RecordChannelReplyDeliveryChunk(_ context.Context, a db.RecordChannelReplyDeliveryChunkParams) (int64, error) {
	if f.turn.OwnerToken != a.OwnerToken {
		return 0, nil
	}
	f.turn.SendState = "known"
	f.turn.ChunksSent = a.ChunksSent
	return 1, nil
}
func (f *fakeDeliveryDB) ResetChannelReplyDeliverySend(_ context.Context, a db.ResetChannelReplyDeliverySendParams) (int64, error) {
	f.resets++
	f.turn.SendState = "none"
	return 1, nil
}
func (f *fakeDeliveryDB) MarkChannelReplyDeliverySendUnknown(_ context.Context, _ pgtype.UUID) (int64, error) {
	if f.turn.SendState != "in_flight" {
		return 0, nil
	}
	f.unknowns++
	f.turn.SendState = "unknown"
	return 1, nil
}
func (f *fakeDeliveryDB) SettleChannelReplyDelivery(_ context.Context, a db.SettleChannelReplyDeliveryParams) (int64, error) {
	if f.turn.OwnerToken != a.OwnerToken || f.turn.Phase == "settled" {
		return 0, nil
	}
	f.settlements++
	f.turn.Phase = "settled"
	return 1, nil
}
func (f *fakeDeliveryDB) SetChatMessageChannelOutboundProvenanceByTask(_ context.Context, a db.SetChatMessageChannelOutboundProvenanceByTaskParams) (int64, error) {
	f.message.ChannelOutboundMessageIds = append([]string(nil), a.MessageIds...)
	return 1, nil
}
func (f *fakeDeliveryDB) RecordChannelOutboundMessage(_ context.Context, a db.RecordChannelOutboundMessageParams) error {
	f.recorded = append(f.recorded, a.OutboundMessageID)
	return nil
}
func (f *fakeDeliveryDB) ListPendingChannelReplyTasks(_ context.Context, p db.ListPendingChannelReplyTasksParams) ([]pgtype.UUID, error) {
	return f.pending[:min(len(f.pending), int(p.RowLimit))], nil
}

func deliveryFixture(t *testing.T, response func(http.ResponseWriter, *http.Request)) (*Outbound, *fakeDeliveryDB, pgtype.UUID, func()) {
	t.Helper()
	id := testUUID()
	instID := testUUID()
	token := uuid.NewString()
	config, _ := json.Marshal(installConfig{AppID: uuid.NewString(), BotTokenEncrypted: base64.StdEncoding.EncodeToString([]byte(token))})
	srv := httptest.NewTLSServer(http.HandlerFunc(response))
	f := &fakeDeliveryDB{
		task:         db.AgentTaskQueue{ID: id, Status: "completed"},
		delivery:     db.ChannelTaskDelivery{TaskID: id, ChannelType: string(TypeZalo), InstallationID: instID, BindingID: testUUID(), ChannelChatID: uuid.NewString()},
		installation: db.ChannelInstallation{ID: instID, Status: "active", Config: config},
		message:      db.ChatMessage{TaskID: id, Role: "assistant", Content: "answer"},
	}
	return NewOutbound(f, nil, srv.URL, srv.Client(), nil), f, id, srv.Close
}
func successReply(w http.ResponseWriter, _ *http.Request) {
	_, _ = io.WriteString(w, `{"ok":true,"result":{"message_id":"42"}}`)
}

func TestOutboundIncompleteProvenanceSettlesForManualReview(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) { sends++; successReply(w, r) })
	defer closeServer()
	f.turn.ChunksSent = 1
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if sends != 0 || f.settlements != 1 || f.turn.Phase != "settled" {
		t.Fatalf("incomplete provenance: sends=%d settlements=%d phase=%s", sends, f.settlements, f.turn.Phase)
	}
}

func TestOutboundEmptyCompletionSettlesWithoutSending(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) { sends++; successReply(w, r) })
	defer closeServer()
	f.missingAssistant = true
	for i := 0; i < 2; i++ {
		if err := o.deliverTask(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	if sends != 0 || f.settlements != 1 || f.turn.Phase != "settled" {
		t.Fatalf("empty completion: sends=%d settlements=%d phase=%s", sends, f.settlements, f.turn.Phase)
	}
}

func TestOutboundTurnIdempotent(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) { sends++; successReply(w, r) })
	defer closeServer()
	for i := 0; i < 2; i++ {
		if err := o.deliverTask(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	if sends != 1 || f.settlements != 1 || f.turn.ChunksSent != 1 || len(f.recorded) != 1 {
		t.Fatalf("sends=%d settled=%d chunks=%d recorded=%v", sends, f.settlements, f.turn.ChunksSent, f.recorded)
	}
}
func TestOutboundResumeRecordedChunk(t *testing.T) {
	var sent []string
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Text string `json:"text"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		sent = append(sent, request.Text)
		_, _ = fmt.Fprintf(w, `{"ok":true,"result":{"message_id":%q}}`, fmt.Sprint(len(sent)+10))
	})
	defer closeServer()
	f.message.Content = strings.Repeat("x", maxMessageRunes) + " y"
	chunks := splitMessage(f.message.Content, maxMessageRunes)
	if len(chunks) != 2 {
		t.Fatalf("expected two chunks, got %d", len(chunks))
	}
	f.exists = true
	f.turn = db.ChannelReplyDelivery{TurnID: id, TaskID: id, ChunksSent: 1, SendState: "known", Phase: "terminal"}
	f.message.ChannelOutboundMessageIds = []string{"prior"}
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 1 || sent[0] != chunks[1] || len(f.message.ChannelOutboundMessageIds) != 2 || f.message.ChannelOutboundMessageIds[0] != "prior" || len(f.recorded) != 1 {
		t.Fatalf("sent=%v ids=%v recorded=%v", sent, f.message.ChannelOutboundMessageIds, f.recorded)
	}
}
func TestOutboundUnknownNetworkNeverRetries(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) { sends++; _, _ = io.WriteString(w, "broken JSON") })
	defer closeServer()
	if err := o.deliverTask(context.Background(), id); err == nil {
		t.Fatal("expected unreadable provider response")
	}
	if f.turn.SendState != "unknown" || f.settlements != 1 || f.unknowns == 0 {
		t.Fatalf("state=%s settled=%d unknowns=%d", f.turn.SendState, f.settlements, f.unknowns)
	}
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if sends != 1 {
		t.Fatalf("unsafe resend: %d", sends)
	}
}
func TestOutboundPermanentRefusalSettles(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		sends++
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"ok":false,"error_code":403}`)
	})
	defer closeServer()
	for i := 0; i < 2; i++ {
		if err := o.deliverTask(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	if sends != 1 || f.settlements != 1 || f.turn.Phase != "settled" {
		t.Fatalf("permanent refusal: sends=%d settlements=%d phase=%s", sends, f.settlements, f.turn.Phase)
	}
}

func TestOutboundDefiniteRefusalCanRetry(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		sends++
		if sends == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"ok":false,"error_code":429}`)
			return
		}
		successReply(w, r)
	})
	defer closeServer()
	if err := o.deliverTask(context.Background(), id); err == nil {
		t.Fatal("expected provider refusal")
	}
	if f.turn.SendState != "none" || f.resets != 1 || f.unknowns != 0 {
		t.Fatalf("state=%s resets=%d unknowns=%d", f.turn.SendState, f.resets, f.unknowns)
	}
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if sends != 2 || f.settlements != 1 {
		t.Fatalf("sends=%d settlements=%d", sends, f.settlements)
	}
}
func TestOutboundFailedTaskAndRecovery(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		sends++
		var request struct {
			Text string `json:"text"`
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		if request.Text != failureNotice {
			t.Errorf("failure text=%q", request.Text)
		}
		successReply(w, r)
	})
	defer closeServer()
	f.task.Status = "failed"
	f.pending = []pgtype.UUID{id}
	o.recoverPending(context.Background())
	if sends != 1 || f.settlements != 1 || len(f.recorded) != 1 {
		t.Fatalf("sends=%d settlements=%d recorded=%v", sends, f.settlements, f.recorded)
	}
}
func TestOutboundSkipsRetryPendingEvent(t *testing.T) {
	o, _, id, closeServer := deliveryFixture(t, successReply)
	defer closeServer()
	bus := events.New()
	o.Register(bus)
	bus.Publish(events.Event{Type: protocol.EventTaskFailed, TaskID: uuid.UUID(id.Bytes).String(), Payload: map[string]any{"retry_pending": true}})
	if len(o.queue) != 0 {
		t.Fatal("pending retry queued a failure notice")
	}
	bus.Publish(events.Event{Type: protocol.EventChatDone, TaskID: uuid.UUID(id.Bytes).String()})
	if len(o.queue) != 1 {
		t.Fatal("completed reply not queued")
	}
}
func TestOutboundUnknownInFlightBeforeRecovery(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) { sends++; successReply(w, r) })
	defer closeServer()
	f.exists = true
	f.turn = db.ChannelReplyDelivery{TurnID: id, TaskID: id, Phase: "terminal", SendState: "in_flight"}
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if sends != 0 || f.turn.SendState != "unknown" || f.settlements != 1 {
		t.Fatalf("sends=%d state=%s settled=%d", sends, f.turn.SendState, f.settlements)
	}
}

func TestOutboundPartialSendRetainsProvenance(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		sends++
		if sends == 1 {
			successReply(w, r)
			return
		}
		_, _ = io.WriteString(w, "broken JSON")
	})
	defer closeServer()
	f.message.Content = strings.Repeat("x", maxMessageRunes) + " y"
	if err := o.deliverTask(context.Background(), id); err == nil {
		t.Fatal("expected uncertain second chunk")
	}
	if sends != 2 || f.turn.ChunksSent != 1 || f.turn.SendState != "unknown" || len(f.recorded) != 1 || len(f.message.ChannelOutboundMessageIds) != 1 || f.settlements != 1 {
		t.Fatalf("sends=%d chunks=%d state=%s outbound=%v ids=%v settled=%d", sends, f.turn.ChunksSent, f.turn.SendState, f.recorded, f.message.ChannelOutboundMessageIds, f.settlements)
	}
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if sends != 2 {
		t.Fatalf("unsafe resend after uncertain second chunk: %d", sends)
	}
}

func TestOutboundAlreadyUnknownSettlesWithoutSend(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) { sends++; successReply(w, r) })
	defer closeServer()
	f.exists = true
	f.turn = db.ChannelReplyDelivery{TurnID: id, TaskID: id, Phase: "terminal", SendState: "unknown"}
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if sends != 0 || f.turn.SendState != "unknown" || f.turn.Phase != "settled" {
		t.Fatalf("sends=%d state=%s phase=%s", sends, f.turn.SendState, f.turn.Phase)
	}
}

func TestRecoveryAdvancesPastFiftyPersistentlyRefusedTasks(t *testing.T) {
	f := &fakeDeliveryDB{}
	for range 51 {
		f.pending = append(f.pending, testUUID())
	}
	o := NewOutbound(f, nil, "", nil, nil)
	first, err := o.pendingBatch(context.Background())
	if err != nil || len(first) != 50 {
		t.Fatalf("first batch len=%d err=%v", len(first), err)
	}
	second, err := o.pendingBatch(context.Background())
	if err != nil || len(second) != 1 || second[0] != f.pending[50] {
		t.Fatalf("newer task not reached: batch=%v err=%v", second, err)
	}
	third, err := o.pendingBatch(context.Background())
	if err != nil || len(third) != 50 {
		t.Fatalf("retry cycle did not reset: len=%d err=%v", len(third), err)
	}
}

func TestOutboundCancelledSettlesWithoutSending(t *testing.T) {
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		sends++
		successReply(w, r)
	})
	defer closeServer()
	f.task.Status = "cancelled"
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if sends != 0 || f.settlements != 1 || f.turn.Phase != "settled" {
		t.Fatalf("cancelled: sends=%d settlements=%d phase=%s", sends, f.settlements, f.turn.Phase)
	}
}

func TestOutboundStopsBetweenChunksWhenTaskCancelled(t *testing.T) {
	sends := 0
	var f *fakeDeliveryDB
	o, fixture, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		sends++
		f.task.Status = "cancelled"
		successReply(w, r)
	})
	f = fixture
	defer closeServer()
	f.message.Content = strings.Repeat("x", maxMessageRunes) + " y"
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if sends != 1 || f.settlements != 1 || f.turn.ChunksSent != 1 {
		t.Fatalf("cancelled mid-send: sends=%d settlements=%d chunks=%d", sends, f.settlements, f.turn.ChunksSent)
	}
}
