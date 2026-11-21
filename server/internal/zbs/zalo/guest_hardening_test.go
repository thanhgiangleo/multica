package zalo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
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

func TestPairInfrastructureFailureAnswersRetryLater(t *testing.T) {
	dbDown := errors.New("connection refused")
	for name, tc := range map[string]struct {
		guest        *fakePairService
		want         string
		wantFailures int
		wantLog      string
	}{
		"redeem database error":   {&fakePairService{redeemErr: dbDown}, guestPairUnavailable, 0, ""},
		"admission database down": {&fakePairService{admitErr: dbDown}, guestPairUnavailable, 0, ""},
		"invalid invitation":      {&fakePairService{redeemErr: ErrGuestInviteInvalid}, guestPairInvalidText, 1, ""},
		"already paired":          {&fakePairService{redeemErr: ErrGuestAlreadyPaired}, guestPairInvalidText, 1, ""},
		"agent not shared":        {&fakePairService{redeemErr: ErrGuestAgentNotShared}, guestPairInvalidText, 0, ""},
		"failure threshold":       {&fakePairService{redeemErr: ErrGuestInviteInvalid, exceeded: "global"}, guestPairInvalidText, 1, "pairing failures exceeded threshold"},
	} {
		t.Run(name, func(t *testing.T) {
			updates := `{"ok":true,"result":[` + textUpdate("1", "PRIVATE", "u1", "/pair "+testInviteCode) + "," + textUpdate("2", "PRIVATE", "u1", "end") + `]}`
			var sends []capturedSend
			srv := pairServer(t, updates, &sends)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var logs bytes.Buffer
			c := &zaloChannel{botID: "bot", botName: "Helper", api: newBotAPI(srv.URL, "test-token", srv.Client()),
				logger: slog.New(slog.NewTextHandler(&logs, nil)), guest: tc.guest,
				handler: func(context.Context, channel.InboundMessage) error { cancel(); return nil }}
			if err := c.Connect(ctx); err != nil {
				t.Fatal(err)
			}
			if len(sends) != 1 || sends[0].text != tc.want {
				t.Fatalf("sends=%+v", sends)
			}
			if strings.Contains(logs.String(), testInviteCode) {
				t.Fatalf("logs contain the code: %s", logs.String())
			}
			if tc.guest.failures != tc.wantFailures {
				t.Fatalf("recorded failures = %d, want %d", tc.guest.failures, tc.wantFailures)
			}
			if tc.wantLog != "" && !strings.Contains(logs.String(), tc.wantLog) {
				t.Fatalf("missing %q in logs: %s", tc.wantLog, logs.String())
			}
		})
	}
}

// A refused pairing reply is logged and the poll loop moves on.
func TestPairReplyFailureDoesNotStallPolling(t *testing.T) {
	updates := `{"ok":true,"result":[` + textUpdate("1", "PRIVATE", "u1", "/pair "+testInviteCode) + "," + textUpdate("2", "PRIVATE", "u1", "end") + `]}`
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/getUpdates") {
			_, _ = io.WriteString(w, updates)
			return
		}
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, `{"ok":false,"error_code":403,"description":"blocked"}`)
	}))
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var logs bytes.Buffer
	var dispatched []channel.InboundMessage
	c := &zaloChannel{botID: "bot", botName: "Helper", api: newBotAPI(srv.URL, "test-token", srv.Client()),
		logger: slog.New(slog.NewTextHandler(&logs, nil)), guest: &fakePairService{},
		handler: func(_ context.Context, msg channel.InboundMessage) error {
			dispatched = append(dispatched, msg)
			cancel()
			return nil
		}}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if len(dispatched) != 1 || dispatched[0].Text != "end" || !strings.Contains(logs.String(), "pairing reply failed") {
		t.Fatalf("dispatched=%+v logs=%s", dispatched, logs.String())
	}
}

func TestZaloStartMatchingIsNotLoose(t *testing.T) {
	for _, tc := range []struct {
		text     string
		consumed bool
	}{
		{"type /start now", false},
		{"please run /start to begin", false},
		{"/start", false},
		{"/start pair", false},
		{"@Helper /start pair", false},
		{"@Helper /start hello", true},
		{"/start hello", true},
		{"please /start " + testInviteCode, true},
		{"try /start " + testInviteCode[:20], true},
		{"/start pair " + testInviteCode, true},
		{"/Start@other " + testInviteCode, true},
		{`he said "/pair x"`, true},
	} {
		if _, consumed := zaloGuestPairCommand(tc.text, "", "Helper"); consumed != tc.consumed {
			t.Errorf("%q: consumed=%v want %v", tc.text, consumed, tc.consumed)
		}
	}
}

func TestRedactBareGuestCodes(t *testing.T) {
	code := testInviteCode
	for in, want := range map[string]string{
		code:                                  guestPairRedaction,
		"here: " + code + ".":                 "here: " + guestPairRedaction + ".",
		"code:" + code + " and " + code:       "code:" + guestPairRedaction + " and " + guestPairRedaction,
		code[:42]:                             code[:42],
		code + "x":                            guestPairRedaction,
		strings.Repeat("0123456789abcdef", 4): strings.Repeat("0123456789abcdef", 4),
		"deploy is failing on staging":        "deploy is failing on staging",
	} {
		if got := redactBareGuestCodes(in); got != want {
			t.Errorf("redactBareGuestCodes(%.12q) = %q", in, got)
		}
	}
}

func imageUpdate(id, chatType, from, caption string) string {
	b, _ := json.Marshal(Update{EventName: "message.image.received", Message: Message{
		MessageID: ZaloID(id), From: Sender{ID: ZaloID(from), DisplayName: "Guest"},
		Chat: Chat{ID: ZaloID("chat-" + chatType), ChatType: chatType}, Caption: caption,
	}})
	return string(b)
}

// A bare code is not an attempt: the message is still a turn, but the code
// never reaches the inbox, the recent window or the agent, and is never redeemed.
func TestBareGuestCodeIsRedactedBeforeInboxAndRecentContext(t *testing.T) {
	updates := `{"ok":true,"result":[` + strings.Join([]string{
		textUpdate("1", "GROUP", "u2", "here: "+testInviteCode),
		imageUpdate("2", "GROUP", "u2", "invite "+testInviteCode),
		textUpdate("3", "GROUP", "u3", "@Helper is "+testInviteCode+" valid?"),
		textUpdate("4", "PRIVATE", "u1", "my code is "+testInviteCode),
	}, ",") + `]}`
	var sends []capturedSend
	srv := pairServer(t, updates, &sends)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var persisted []channel.InboundMessage
	guest := &fakePairService{}
	c := &zaloChannel{botID: "bot", botName: "Helper", api: newBotAPI(srv.URL, "test-token", srv.Client()), logger: slog.Default(),
		recent: newRecentContextBuffer(DefaultRecentContextSize), guest: guest, installationID: testUUID(),
		inbox: fakeInboundInbox(func(_ context.Context, msg channel.InboundMessage) error {
			persisted = append(persisted, msg)
			if msg.Source.ChatType == channel.ChatTypeP2P {
				cancel()
			}
			return nil
		}),
		handler: func(context.Context, channel.InboundMessage) error { return nil }}
	if err := c.Connect(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sends) != 0 || guest.admits != 0 || len(guest.redeemed) != 0 {
		t.Fatalf("bare code treated as an attempt: sends=%+v admits=%d", sends, guest.admits)
	}
	if len(persisted) != 2 {
		t.Fatalf("persisted=%+v", persisted)
	}
	for _, msg := range persisted {
		if strings.Contains(msg.Text, testInviteCode[:20]) || strings.Contains(msg.CommandText, testInviteCode[:20]) {
			t.Fatalf("bare code reached the inbox: text=%q command=%q", msg.Text, msg.CommandText)
		}
		if !strings.Contains(msg.Text, guestPairRedaction) {
			t.Fatalf("redaction marker missing: %q", msg.Text)
		}
	}
	for _, entry := range c.recent.Snapshot("chat-GROUP", "") {
		if strings.Contains(entry.Text, testInviteCode[:20]) {
			t.Fatalf("bare code in recent window: %q", entry.Text)
		}
	}
}

type fakeZaloAttemptStore struct {
	counts   map[string]int32
	err      error
	errOn    int
	calls    int
	prunes   []time.Time
	pruneErr error
}

func (f *fakeZaloAttemptStore) CountZaloGuestAttempt(_ context.Context, p db.CountZaloGuestAttemptParams) (int32, error) {
	f.calls++
	if f.err != nil && (f.errOn == 0 || f.errOn == f.calls) {
		return 0, f.err
	}
	if f.counts == nil {
		f.counts = map[string]int32{}
	}
	key := p.ScopeHash + "@" + p.WindowStart.Time.String()
	f.counts[key]++
	return f.counts[key], nil
}

func (f *fakeZaloAttemptStore) DeleteExpiredZaloGuestAttempts(_ context.Context, before pgtype.Timestamptz) (int64, error) {
	f.prunes = append(f.prunes, before.Time)
	return 0, f.pruneErr
}

// Admission charges only the sender's budget; exhausted wide counters never
// refuse a well-formed attempt.
func TestZaloAdmitPairAttemptChargesSenderOnly(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	store := &fakeZaloAttemptStore{counts: map[string]int32{}}
	s := &GuestService{attempts: store, now: func() time.Time { return now }}
	inst := testUUID()
	window := now.Truncate(guestAttemptWindow).String()
	wide := []string{hashBindingToken("installation:"+inst.String()) + "@" + window, hashBindingToken("global") + "@" + window}
	for _, key := range wide {
		store.counts[key] = 100000
	}
	for i := 0; i < 50; i++ {
		err := s.AdmitPairAttempt(context.Background(), inst, "attacker")
		if (i < 5) != (err == nil) {
			t.Fatalf("attempt %d: err=%v", i, err)
		}
	}
	for _, key := range wide {
		if got := store.counts[key]; got != 100000 {
			t.Fatalf("admission charged a wide counter: %d", got)
		}
	}
	if err := s.AdmitPairAttempt(context.Background(), inst, "someone-else"); err != nil {
		t.Fatalf("second sender throttled by exhausted wide counters: %v", err)
	}
}

func TestZaloRecordPairFailureReportsExceededScope(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	store := &fakeZaloAttemptStore{counts: map[string]int32{}}
	s := &GuestService{attempts: store, now: func() time.Time { return now }}
	inst := testUUID()
	for i := 1; i <= 300; i++ {
		if scope, err := s.RecordPairFailure(context.Background(), inst); err != nil || scope != "" {
			t.Fatalf("failure %d: scope=%q err=%v", i, scope, err)
		}
	}
	if scope, _ := s.RecordPairFailure(context.Background(), inst); scope != "installation" {
		t.Fatalf("301st failure scope = %q, want installation", scope)
	}
	store.counts[hashBindingToken("global")+"@"+now.Truncate(guestAttemptWindow).String()] = 2000
	if scope, _ := s.RecordPairFailure(context.Background(), testUUID()); scope != "global" {
		t.Fatalf("global overflow scope = %q, want global", scope)
	}
}

func TestZaloAdmitPairAttemptFailsClosedAndPrunes(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	for _, errOn := range []int{1} {
		store := &fakeZaloAttemptStore{err: errors.New("db down"), errOn: errOn}
		err := (&GuestService{attempts: store, now: func() time.Time { return now }}).AdmitPairAttempt(context.Background(), testUUID(), "u1")
		if err == nil || errors.Is(err, ErrGuestThrottled) {
			t.Fatalf("errOn=%d: %v", errOn, err)
		}
	}
	store := &fakeZaloAttemptStore{pruneErr: errors.New("prune failed")}
	s := &GuestService{attempts: store, now: func() time.Time { return now }}
	for _, sender := range []string{"a", "b", "c"} {
		if err := s.AdmitPairAttempt(context.Background(), testUUID(), sender); err != nil {
			t.Fatalf("prune failure affected admission: %v", err)
		}
	}
	if len(store.prunes) != 1 || !store.prunes[0].Equal(now.Add(-guestAttemptRetention)) {
		t.Fatalf("prunes=%v", store.prunes)
	}
	now = now.Add(guestAttemptPruneEvery)
	_ = s.AdmitPairAttempt(context.Background(), testUUID(), "d")
	if len(store.prunes) != 2 {
		t.Fatalf("no prune after the interval: %v", store.prunes)
	}
}

// guestErrOnCall fails exactly one grant lookup.
type guestErrOnCall struct {
	calls, errOn int
}

func (g *guestErrOnCall) Active(context.Context, pgtype.UUID, pgtype.UUID, int64) (bool, error) {
	g.calls++
	if g.calls == g.errOn {
		return false, errors.New("database unavailable")
	}
	return true, nil
}

// A lookup error right before the provider call proves nothing was sent: the
// turn must go back to retryable, not be marked unknown and settled.
func TestZaloPreSendGuestLookupErrorResetsForRetry(t *testing.T) {
	// Checks per chunk: deliverTask (1), staleReason (2), pre-call (3).
	guest := &guestErrOnCall{errOn: 3}
	o, f, id, sends := guestDeliveryFixture(t, guest)
	if err := o.deliverTask(context.Background(), id); err == nil {
		t.Fatal("lookup error did not surface for retry")
	}
	if *sends != 0 || f.unknowns != 0 || f.settlements != 0 || f.resets != 1 || f.turn.SendState != "none" {
		t.Fatalf("sends=%d unknowns=%d settlements=%d resets=%d state=%s", *sends, f.unknowns, f.settlements, f.resets, f.turn.SendState)
	}
	if err := o.deliverTask(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if *sends != 1 || f.turn.Phase != "settled" {
		t.Fatalf("retry did not deliver: sends=%d phase=%s", *sends, f.turn.Phase)
	}
}

func TestRedactGluedGuestCodes(t *testing.T) {
	code := testInviteCode
	long := strings.Repeat("Ab", 30)
	for in, want := range map[string]string{
		"join-" + code:                        guestPairRedaction,
		"invite_" + code:                      guestPairRedaction,
		code + "_x":                           guestPairRedaction,
		"see invite_" + code + "_now.":        "see " + guestPairRedaction + ".",
		long + code[:36]:                      guestPairRedaction,
		long + code[:37]:                      long + code[:37],
		strings.Repeat("0123456789abcdef", 4): strings.Repeat("0123456789abcdef", 4),
		"zalo-guest-attempt-window-start-index-migration-x": "zalo-guest-attempt-window-start-index-migration-x",
		code[:42]: code[:42],
	} {
		if got := redactBareGuestCodes(in); got != want {
			t.Errorf("redactBareGuestCodes(%.16q) = %q", in, got)
		}
	}
}
