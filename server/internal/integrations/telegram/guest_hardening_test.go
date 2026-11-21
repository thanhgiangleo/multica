package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// testInviteCode has the exact shape Issue generates: 43 base64url chars.
const testInviteCode = "Ab3_Ab3-Ab3_Ab3-Ab3_Ab3-Ab3_Ab3-Ab3_Ab3-xyz"

type fakeTelegramPairService struct {
	admitErr  error
	redeemErr error
	admits    int
	redeemed  int
	failures  int
	exceeded  string
}

func (f *fakeTelegramPairService) RecordPairFailure(context.Context, pgtype.UUID) (string, error) {
	f.failures++
	return f.exceeded, nil
}

func (f *fakeTelegramPairService) AdmitPairAttempt(context.Context, pgtype.UUID, string) error {
	f.admits++
	return f.admitErr
}

func (f *fakeTelegramPairService) Redeem(context.Context, pgtype.UUID, string, string, string) (db.TelegramGuestGrant, error) {
	f.redeemed++
	return db.TelegramGuestGrant{}, f.redeemErr
}

// failingPairChannel answers every sendMessage with the given Bot API error.
func failingPairChannel(t *testing.T, status int, body string, guest guestPairService) (*telegramChannel, *[]string, *bytes.Buffer) {
	t.Helper()
	var replies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var p sendMessageParams
		_ = json.NewDecoder(r.Body).Decode(&p)
		replies = append(replies, p.Text)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	var logs bytes.Buffer
	c := &telegramChannel{botID: 999, botUsername: "my_bot", api: newBotAPI(srv.URL, "test-token", srv.Client()),
		logger: slog.New(slog.NewTextHandler(&logs, nil)), guest: guest,
		handler: func(context.Context, channel.InboundMessage) error {
			t.Error("pair attempt reached the engine")
			return nil
		}}
	return c, &replies, &logs
}

func privatePair(text string) Update {
	return Update{UpdateID: 1, Message: &Message{MessageID: 1, From: &User{ID: 7}, Chat: Chat{ID: 42, Type: "private"}, Text: text}}
}

// A pairing reply Telegram refuses must not fail the update: returning the
// error ended Connect, the Supervisor reconnected, the unconfirmed update was
// redelivered and failed again, forever.
func TestPairReplyFailureConsumesUpdate(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		body   string
	}{
		"blocked by user": {http.StatusForbidden, `{"ok":false,"error_code":403,"description":"Forbidden: bot was blocked by the user"}`},
		"rate limited":    {http.StatusTooManyRequests, `{"ok":false,"error_code":429,"description":"Too Many Requests","parameters":{"retry_after":30}}`},
		"server error":    {http.StatusBadGateway, `{"ok":false,"error_code":502,"description":"Bad Gateway"}`},
	} {
		t.Run(name, func(t *testing.T) {
			guest := &fakeTelegramPairService{}
			c, replies, logs := failingPairChannel(t, tc.status, tc.body, guest)
			if err := c.dispatch(context.Background(), privatePair("/pair "+testInviteCode)); err != nil {
				t.Fatalf("failed pairing reply escaped dispatch: %v", err)
			}
			if len(*replies) != 1 || guest.redeemed != 1 {
				t.Fatalf("replies=%d redeemed=%d", len(*replies), guest.redeemed)
			}
			if !strings.Contains(logs.String(), "pairing reply failed") || strings.Contains(logs.String(), testInviteCode) {
				t.Fatalf("reply failure not logged safely: %s", logs.String())
			}
		})
	}
}

func TestPairInfrastructureFailureFailsClosedWithoutRedelivery(t *testing.T) {
	dbDown := errors.New("connection refused")
	for name, tc := range map[string]struct {
		guest        *fakeTelegramPairService
		text         string
		want         string
		wantRedeem   int
		wantFailures int
	}{
		"redeemed":                {&fakeTelegramPairService{}, "/pair " + testInviteCode, guestPairedText, 1, 0},
		"invalid invitation":      {&fakeTelegramPairService{redeemErr: ErrGuestInviteInvalid}, "/pair " + testInviteCode, guestPairInvalidText, 1, 1},
		"already paired":          {&fakeTelegramPairService{redeemErr: ErrGuestAlreadyPaired}, "/pair " + testInviteCode, guestPairInvalidText, 1, 1},
		"malformed code":          {&fakeTelegramPairService{}, "/pair nope", guestPairInvalidText, 0, 1},
		"redeem database error":   {&fakeTelegramPairService{redeemErr: dbDown}, "/pair " + testInviteCode, guestPairUnavailable, 1, 0},
		"agent not shared":        {&fakeTelegramPairService{redeemErr: ErrGuestAgentNotShared}, "/pair " + testInviteCode, guestPairInvalidText, 1, 0},
		"admission database down": {&fakeTelegramPairService{admitErr: dbDown}, "/pair " + testInviteCode, guestPairUnavailable, 0, 0},
		"throttled":               {&fakeTelegramPairService{admitErr: ErrGuestThrottled}, "/pair " + testInviteCode, guestPairUnavailable, 0, 0},
	} {
		t.Run(name, func(t *testing.T) {
			c, sends, _ := pairTestChannel(t, testInviteCode)
			c.guest = tc.guest
			if err := c.dispatch(context.Background(), privatePair(tc.text)); err != nil {
				t.Fatalf("pair attempt failed the update: %v", err)
			}
			if len(*sends) != 1 || (*sends)[0].Text != tc.want || tc.guest.redeemed != tc.wantRedeem {
				t.Fatalf("sends=%+v redeemed=%d", *sends, tc.guest.redeemed)
			}
			if tc.guest.failures != tc.wantFailures {
				t.Fatalf("recorded failures = %d, want %d", tc.guest.failures, tc.wantFailures)
			}
		})
	}
}

func TestTelegramFactoryLeavesNilGuestServiceUnset(t *testing.T) {
	cfg := channel.Config{Raw: []byte(`{"app_id":"123","bot_token_encrypted":"MTIzOnNlY3JldA=="}`)}
	built, err := newTelegramFactory(ChannelDeps{Decrypt: func(b []byte) ([]byte, error) { return b, nil }})(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if built.(*telegramChannel).guest != nil {
		t.Fatal("typed-nil guest service would panic on the first attempt")
	}
}

type fakeAttemptStore struct {
	counts   map[string]int32
	order    []string
	err      error
	errOn    int
	calls    int
	prunes   []time.Time
	pruneErr error
}

func (f *fakeAttemptStore) CountTelegramGuestAttempt(_ context.Context, p db.CountTelegramGuestAttemptParams) (int32, error) {
	f.calls++
	if f.err != nil && (f.errOn == 0 || f.errOn == f.calls) {
		return 0, f.err
	}
	if f.counts == nil {
		f.counts = map[string]int32{}
	}
	key := p.ScopeHash + "@" + p.WindowStart.Time.String()
	f.counts[key]++
	f.order = append(f.order, p.ScopeHash)
	return f.counts[key], nil
}

func (f *fakeAttemptStore) DeleteExpiredTelegramGuestAttempts(_ context.Context, before pgtype.Timestamptz) (int64, error) {
	f.prunes = append(f.prunes, before.Time)
	return 0, f.pruneErr
}

func attemptService(store *fakeAttemptStore, now *time.Time) *GuestService {
	return &GuestService{attempts: store, now: func() time.Time { return *now }}
}

// Admission charges only the sender's budget. The installation and global
// counters must never refuse a well-formed attempt: a spammer burning them
// would otherwise keep every legitimate invite unusable.
func TestAdmitPairAttemptChargesSenderOnly(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	store := &fakeAttemptStore{counts: map[string]int32{}}
	s := attemptService(store, &now)
	inst := telegramTestUUID(1)
	window := now.Truncate(guestAttemptWindow).String()
	installKey := hashBindingToken("installation:"+inst.String()) + "@" + window
	globalKey := hashBindingToken("global") + "@" + window
	store.counts[installKey] = 100000
	store.counts[globalKey] = 100000
	for i := 0; i < 50; i++ {
		err := s.AdmitPairAttempt(context.Background(), inst, "attacker")
		if i < 5 && err != nil {
			t.Fatalf("attempt %d rejected: %v", i, err)
		}
		if i >= 5 && !errors.Is(err, ErrGuestThrottled) {
			t.Fatalf("attempt %d admitted past the sender cap: %v", i, err)
		}
	}
	if store.counts[installKey] != 100000 || store.counts[globalKey] != 100000 {
		t.Fatalf("admission charged wide counters: installation=%d global=%d", store.counts[installKey], store.counts[globalKey])
	}
	if err := s.AdmitPairAttempt(context.Background(), inst, "someone-else"); err != nil {
		t.Fatalf("second sender throttled by exhausted wide counters: %v", err)
	}
}

// Wide counters only count failed redemptions and report, never refuse.
func TestRecordPairFailureReportsExceededScope(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	store := &fakeAttemptStore{counts: map[string]int32{}}
	s := attemptService(store, &now)
	inst := telegramTestUUID(1)
	window := now.Truncate(guestAttemptWindow).String()
	for i := 1; i <= 300; i++ {
		scope, err := s.RecordPairFailure(context.Background(), inst)
		if err != nil || scope != "" {
			t.Fatalf("failure %d: scope=%q err=%v", i, scope, err)
		}
	}
	if scope, _ := s.RecordPairFailure(context.Background(), inst); scope != "installation" {
		t.Fatalf("301st failure scope = %q, want installation", scope)
	}
	store.counts[hashBindingToken("global")+"@"+window] = 2000
	if scope, _ := s.RecordPairFailure(context.Background(), telegramTestUUID(2)); scope != "global" {
		t.Fatalf("global overflow scope = %q, want global", scope)
	}
}

func TestPairFailureThresholdIsLoggedWithoutCode(t *testing.T) {
	c, sends, _ := pairTestChannel(t, testInviteCode)
	var logs bytes.Buffer
	c.logger = slog.New(slog.NewTextHandler(&logs, nil))
	guest := &fakeTelegramPairService{redeemErr: ErrGuestInviteInvalid, exceeded: "installation"}
	c.guest = guest
	if err := c.dispatch(context.Background(), privatePair("/pair "+testInviteCode)); err != nil {
		t.Fatal(err)
	}
	if len(*sends) != 1 || (*sends)[0].Text != guestPairInvalidText {
		t.Fatalf("reply changed when the threshold was exceeded: %+v", *sends)
	}
	if !strings.Contains(logs.String(), "pairing failures exceeded threshold") || strings.Contains(logs.String(), testInviteCode) {
		t.Fatalf("threshold not logged safely: %s", logs.String())
	}
}

func TestAdmitPairAttemptFailsClosedOnDatabaseError(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, errOn := range []int{1} {
		store := &fakeAttemptStore{err: errors.New("db down"), errOn: errOn}
		err := attemptService(store, &now).AdmitPairAttempt(context.Background(), telegramTestUUID(1), "u1")
		if err == nil || errors.Is(err, ErrGuestThrottled) {
			t.Fatalf("errOn=%d: database error admitted or mislabelled: %v", errOn, err)
		}
	}
	if err := (&GuestService{now: time.Now}).AdmitPairAttempt(context.Background(), telegramTestUUID(1), "u1"); !errors.Is(err, ErrGuestThrottled) {
		t.Fatalf("service without a store admitted: %v", err)
	}
}

func TestAdmitPairAttemptPrunesAtMostOncePerInterval(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	store := &fakeAttemptStore{pruneErr: errors.New("prune failed")}
	s := attemptService(store, &now)
	for i := 0; i < 3; i++ {
		if err := s.AdmitPairAttempt(context.Background(), telegramTestUUID(1), "u"+string(rune('a'+i))); err != nil {
			t.Fatalf("prune failure affected admission: %v", err)
		}
	}
	if len(store.prunes) != 1 || !store.prunes[0].Equal(now.Add(-guestAttemptRetention)) {
		t.Fatalf("prunes=%v", store.prunes)
	}
	now = now.Add(guestAttemptPruneEvery)
	_ = s.AdmitPairAttempt(context.Background(), telegramTestUUID(1), "later")
	if len(store.prunes) != 2 {
		t.Fatalf("no prune after the interval: %v", store.prunes)
	}
}

func TestRedactBareGuestCodes(t *testing.T) {
	code := testInviteCode
	for in, want := range map[string]string{
		code:                                  guestPairRedaction,
		"here: " + code + ".":                 "here: " + guestPairRedaction + ".",
		"(" + code + ")":                      "(" + guestPairRedaction + ")",
		`"` + code + `", and ` + code:         `"` + guestPairRedaction + `", and ` + guestPairRedaction,
		"code:" + code:                        "code:" + guestPairRedaction,
		"line1\n" + code + "\nline3":          "line1\n" + guestPairRedaction + "\nline3",
		code[:42]:                             code[:42],
		code + "x":                            guestPairRedaction,
		strings.Repeat("0123456789abcdef", 4): strings.Repeat("0123456789abcdef", 4), // sha256 hex
		"deploy is failing on staging":        "deploy is failing on staging",
		"https://example.com/a/b?x=1":         "https://example.com/a/b?x=1",
	} {
		if got := redactBareGuestCodes(in); got != want {
			t.Errorf("redactBareGuestCodes(%.12q) = %q", in, got)
		}
	}
}

// A bare code is not an attempt: the message still reaches the agent, but the
// code never enters the turn, the recent window or a later quote.
func TestBareGuestCodeIsRedactedEverywhere(t *testing.T) {
	c, sends, handled := pairTestChannel(t, testInviteCode)
	c.guest = &fakeTelegramPairService{}
	ada := &User{ID: 111, FirstName: "Ada"}
	bob := &User{ID: 222, FirstName: "Bob"}
	ctx := context.Background()
	// Unaddressed group chatter with a bare code lands in the recent window.
	if err := c.dispatch(ctx, groupUpdate(1, bob, "here: "+testInviteCode, nil, 0)); err != nil {
		t.Fatal(err)
	}
	// A captioned photo carries one too.
	photo := &Message{MessageID: 2, From: bob, Chat: Chat{ID: -100200, Type: "supergroup"},
		Caption: "invite " + testInviteCode, Photo: []PhotoSize{{FileID: "p"}}}
	if err := c.dispatch(ctx, Update{UpdateID: 2, Message: photo}); err != nil {
		t.Fatal(err)
	}
	for _, entry := range c.recent.Snapshot(-100200, 0) {
		if strings.Contains(entry.Text, testInviteCode[:20]) {
			t.Fatalf("bare code in recent window: %q", entry.Text)
		}
	}
	// Addressed message with its own bare code, quoting Bob's.
	quoted := &Message{MessageID: 1, From: bob, Chat: Chat{ID: -100200, Type: "supergroup"}, Text: "here: " + testInviteCode}
	if err := c.dispatch(ctx, groupUpdate(3, ada, "@my_bot is "+testInviteCode+" valid?", quoted, 0)); err != nil {
		t.Fatal(err)
	}
	// A private message with a bare code is a normal turn, never a redemption.
	if err := c.dispatch(ctx, privatePair("my code is "+testInviteCode)); err != nil {
		t.Fatal(err)
	}
	if len(*sends) != 0 || c.guest.(*fakeTelegramPairService).redeemed != 0 {
		t.Fatalf("bare code treated as a pairing attempt: sends=%d", len(*sends))
	}
	// Bob's unaddressed line, Ada's addressed question and the private turn;
	// the unaddressed photo is buffered only.
	if len(*handled) != 3 {
		t.Fatalf("bare-code messages not dispatched: %d", len(*handled))
	}
	for _, msg := range *handled {
		if strings.Contains(msg.Text, testInviteCode[:20]) || strings.Contains(msg.CommandText, testInviteCode[:20]) {
			t.Fatalf("bare code reached the engine: text=%q command=%q", msg.Text, msg.CommandText)
		}
		if !strings.Contains(msg.Text, guestPairRedaction) {
			t.Fatalf("redaction marker missing: %q", msg.Text)
		}
	}
}

type guestGateQueries struct {
	*guestFenceOutboundQueries
	settles []string
}

func (q *guestGateQueries) SettleChannelReplyDelivery(_ context.Context, p db.SettleChannelReplyDeliveryParams) (int64, error) {
	q.settles = append(q.settles, p.SettledReason)
	return 1, nil
}

// A transient grant lookup failure must not settle the reply as
// guest_grant_inactive: only a definite inactive grant may drop it.
func TestGuestTerminalGateRetriesLookupErrors(t *testing.T) {
	f := &guestGateQueries{guestFenceOutboundQueries: &guestFenceOutboundQueries{active: true, checkErr: errors.New("database unavailable"), delivery: db.ChannelTaskDelivery{
		InstallationID: telegramTestUUID(1), GuestShadowUserID: telegramTestUUID(9), GuestGrantGeneration: pgtype.Int8{Int64: 3, Valid: true},
	}}}
	o := NewOutbound(f, nil, "", nil, testLogger())
	reply := &terminalReply{lease: &deliveryLease{}, target: &replyTarget{
		installationID: telegramTestUUID(1), guestShadowUserID: telegramTestUUID(9), guestGrantGeneration: 3,
	}}
	for i := 1; i < maxGuestCheckErrorAttempts; i++ {
		result, ok := o.guestTerminalGate(context.Background(), reply)
		if ok || result.done || result.retryAt.IsZero() {
			t.Fatalf("attempt %d: lookup error did not defer: ok=%v result=%+v", i, ok, result)
		}
	}
	if len(f.settles) != 0 {
		t.Fatalf("lookup error settled the reply while retrying: %v", f.settles)
	}
	// No durable re-enqueue exists, so an exhausted budget settles with its
	// own reason instead of leaving the turn released and stranded.
	result, ok := o.guestTerminalGate(context.Background(), reply)
	if ok || !result.done || result.err == nil {
		t.Fatalf("exhausted budget must end the attempt with an error: %+v", result)
	}
	if len(f.settles) != 1 || f.settles[0] != "guest_check_unavailable" {
		t.Fatalf("settles=%v", f.settles)
	}
	f.settles = nil

	// Recovery resets the budget and lets the reply through.
	f.checkErr = nil
	reply.guestCheckAttempts = 3
	if _, ok := o.guestTerminalGate(context.Background(), reply); !ok || reply.guestCheckAttempts != 0 {
		t.Fatalf("active grant blocked: ok=%v attempts=%d", ok, reply.guestCheckAttempts)
	}
	// A definite inactive grant settles.
	f.active = false
	if result, ok := o.guestTerminalGate(context.Background(), reply); ok || !result.done || result.err != nil {
		t.Fatalf("inactive grant: ok=%v result=%+v", ok, result)
	}
	if len(f.settles) != 1 || f.settles[0] != "guest_grant_inactive" {
		t.Fatalf("settles=%v", f.settles)
	}
}

// Codes glued to '-'/'_'-joined words form one longer alphabet run.
func TestRedactGluedGuestCodes(t *testing.T) {
	code := testInviteCode
	long := strings.Repeat("Ab", 30) // 60 chars, mixed case
	for in, want := range map[string]string{
		"join-" + code:                        guestPairRedaction,
		"invite_" + code:                      guestPairRedaction,
		code + "_x":                           guestPairRedaction,
		"see invite_" + code + "_now.":        "see " + guestPairRedaction + ".",
		"x" + code[:42]:                       guestPairRedaction, // exactly 43
		long + code[:36]:                      guestPairRedaction, // 96
		long + code[:37]:                      long + code[:37],   // 97: too long
		strings.Repeat("0123456789abcdef", 4): strings.Repeat("0123456789abcdef", 4),
		"telegram-guest-attempt-window-start-index-migration": "telegram-guest-attempt-window-start-index-migration",
		code[:42]: code[:42],
	} {
		if got := redactBareGuestCodes(in); got != want {
			t.Errorf("redactBareGuestCodes(%.16q) = %q", in, got)
		}
	}
	// Telegram also applies it through the shared redaction entry point.
	if got := redactGuestPairSecrets("join-" + code); got != guestPairRedaction {
		t.Errorf("glued code survived redactGuestPairSecrets: %q", got)
	}
}

// A lookup error while resolving the target is not an inactive grant: the
// terminal path keeps the target and lets guestTerminalGate decide.
func TestResolveTargetReportsGuestLookupErrorWithTarget(t *testing.T) {
	f := &guestFenceOutboundQueries{active: true, checkErr: errors.New("database unavailable"), delivery: db.ChannelTaskDelivery{
		TaskID: telegramTestUUID(2), BindingID: telegramTestUUID(7), InstallationID: telegramTestUUID(1),
		ChannelType: string(TypeTelegram), ChannelChatID: "42", Config: []byte(`{"chat_id":"42"}`),
		GuestShadowUserID: telegramTestUUID(9), GuestGrantGeneration: pgtype.Int8{Int64: 3, Valid: true},
	}}
	o := NewOutbound(f, nil, "", nil, testLogger())
	target, err := o.resolveTarget(context.Background(), telegramTestEvent(), false)
	if !errors.Is(err, errGuestGrantUnknown) || target == nil || target.guestGrantGeneration != 3 {
		t.Fatalf("target=%+v err=%v", target, err)
	}
	f.checkErr, f.active = nil, false
	if target, err := o.resolveTarget(context.Background(), telegramTestEvent(), false); target != nil || err != nil {
		t.Fatalf("inactive grant resolved: target=%+v err=%v", target, err)
	}
}

type flakyGrantQueries struct {
	*guestFenceOutboundQueries
	failures int
}

func (q *flakyGrantQueries) CheckTelegramGuestGrant(ctx context.Context, p db.CheckTelegramGuestGrantParams) (bool, error) {
	if q.failures > 0 {
		q.failures--
		q.checks++
		return false, errors.New("database unavailable")
	}
	return q.guestFenceOutboundQueries.CheckTelegramGuestGrant(ctx, p)
}

// Files follow text that is already in the chat; a transient lookup error
// must not drop them silently.
func TestGuestAttachmentActiveRetriesLookupErrors(t *testing.T) {
	base := &guestFenceOutboundQueries{active: true, delivery: db.ChannelTaskDelivery{
		InstallationID: telegramTestUUID(1), GuestShadowUserID: telegramTestUUID(9), GuestGrantGeneration: pgtype.Int8{Int64: 3, Valid: true},
	}}
	target := &replyTarget{installationID: telegramTestUUID(1), guestShadowUserID: telegramTestUUID(9), guestGrantGeneration: 3}
	var logs bytes.Buffer
	q := &flakyGrantQueries{guestFenceOutboundQueries: base, failures: attachmentLookupAttempts - 1}
	o := NewOutbound(q, nil, "", nil, slog.New(slog.NewTextHandler(&logs, nil)))
	o.wait = func(context.Context, time.Duration) error { return nil }
	if !o.guestAttachmentActive(context.Background(), target) {
		t.Fatal("transient lookup error dropped the attachments")
	}
	q.failures = attachmentLookupAttempts
	if o.guestAttachmentActive(context.Background(), target) || !strings.Contains(logs.String(), "level=ERROR") {
		t.Fatalf("persistent lookup error must stop and log at Error: %s", logs.String())
	}
	base.active = false
	if o.guestAttachmentActive(context.Background(), target) {
		t.Fatal("inactive grant delivered attachments")
	}
}
