package zalo

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type fakeIdentityQueries struct {
	binding    db.ChannelUserBinding
	bindingErr error
	memberErr  error
	agent      db.Agent
}

func (f fakeIdentityQueries) GetChannelUserBindingByUserID(context.Context, db.GetChannelUserBindingByUserIDParams) (db.ChannelUserBinding, error) {
	return f.binding, f.bindingErr
}
func (f fakeIdentityQueries) GetMemberByUserAndWorkspace(context.Context, db.GetMemberByUserAndWorkspaceParams) (db.Member, error) {
	return db.Member{}, f.memberErr
}
func (f fakeIdentityQueries) GetAgentInWorkspace(context.Context, db.GetAgentInWorkspaceParams) (db.Agent, error) {
	return f.agent, nil
}
func (f fakeIdentityQueries) ListAgentInvocationTargets(context.Context, pgtype.UUID) ([]db.AgentInvocationTarget, error) {
	return nil, nil
}

type fakeGuestLookup struct {
	grant db.ZaloGuestGrant
	err   error
	calls int
}

func (f *fakeGuestLookup) ResolveGuest(context.Context, pgtype.UUID, string) (db.ZaloGuestGrant, error) {
	f.calls++
	return f.grant, f.err
}

func TestZaloIdentityResolverBindingFirstAndGuestFenced(t *testing.T) {
	ws, agentID, shadow, member := testUUID(), testUUID(), testUUID(), testUUID()
	inst := engine.ResolvedInstallation{ID: testUUID(), WorkspaceID: ws, AgentID: agentID, Active: true}
	msg := channel.InboundMessage{Source: channel.Source{ChatType: channel.ChatTypeP2P, SenderID: "zalo-user"}}
	activeGrant := db.ZaloGuestGrant{WorkspaceID: ws, AgentID: agentID, ShadowUserID: shadow, GrantGeneration: 3}
	unbound := fakeIdentityQueries{bindingErr: pgx.ErrNoRows}

	t.Run("bound member wins and never consults guest", func(t *testing.T) {
		guest := &fakeGuestLookup{grant: activeGrant}
		r := &identityResolver{q: fakeIdentityQueries{binding: db.ChannelUserBinding{MulticaUserID: member}, agent: db.Agent{ID: agentID, OwnerID: member}}, guest: guest}
		id, err := r.ResolveSender(context.Background(), inst, msg)
		if err != nil || id.UserID != member || id.Kind != engine.SenderMember || guest.calls != 0 {
			t.Fatalf("identity=%+v err=%v guestCalls=%d", id, err, guest.calls)
		}
	})
	t.Run("removed member never falls back to guest", func(t *testing.T) {
		guest := &fakeGuestLookup{grant: activeGrant}
		r := &identityResolver{q: fakeIdentityQueries{binding: db.ChannelUserBinding{MulticaUserID: member}, memberErr: pgx.ErrNoRows}, guest: guest}
		if _, err := r.ResolveSender(context.Background(), inst, msg); !errors.Is(err, engine.ErrSenderNotMember) || guest.calls != 0 {
			t.Fatalf("err=%v guestCalls=%d", err, guest.calls)
		}
	})
	t.Run("binding lookup error never falls back to guest", func(t *testing.T) {
		guest := &fakeGuestLookup{grant: activeGrant}
		r := &identityResolver{q: fakeIdentityQueries{bindingErr: errors.New("db down")}, guest: guest}
		if _, err := r.ResolveSender(context.Background(), inst, msg); err == nil || guest.calls != 0 {
			t.Fatalf("err=%v guestCalls=%d", err, guest.calls)
		}
	})
	t.Run("active guest carries shadow and generation", func(t *testing.T) {
		r := &identityResolver{q: unbound, guest: &fakeGuestLookup{grant: activeGrant}}
		id, err := r.ResolveSender(context.Background(), inst, msg)
		if err != nil || id.UserID != shadow || id.Kind != engine.SenderGuest || id.GrantGeneration != 3 {
			t.Fatalf("identity=%+v err=%v", id, err)
		}
	})
	for name, tc := range map[string]struct {
		guest guestLookup
		inst  engine.ResolvedInstallation
		want  error
	}{
		"no guest service":       {nil, inst, engine.ErrSenderUnbound},
		"no grant":               {&fakeGuestLookup{err: pgx.ErrNoRows}, inst, engine.ErrSenderUnbound},
		"revoked or stale grant": {&fakeGuestLookup{err: ErrGuestInviteInvalid}, inst, engine.ErrSenderNotAllowed},
		"other agent":            {&fakeGuestLookup{grant: db.ZaloGuestGrant{WorkspaceID: ws, AgentID: testUUID(), ShadowUserID: shadow, GrantGeneration: 1}}, inst, engine.ErrSenderNotAllowed},
		"zero generation":        {&fakeGuestLookup{grant: db.ZaloGuestGrant{WorkspaceID: ws, AgentID: agentID, ShadowUserID: shadow}}, inst, engine.ErrSenderNotAllowed},
		"inactive installation":  {&fakeGuestLookup{grant: activeGrant}, engine.ResolvedInstallation{ID: inst.ID, WorkspaceID: ws, AgentID: agentID}, engine.ErrSenderNotAllowed},
	} {
		t.Run(name, func(t *testing.T) {
			r := &identityResolver{q: unbound, guest: tc.guest}
			if _, err := r.ResolveSender(context.Background(), tc.inst, msg); !errors.Is(err, tc.want) {
				t.Fatalf("err=%v want %v", err, tc.want)
			}
		})
	}
	t.Run("guest lookup failure propagates", func(t *testing.T) {
		r := &identityResolver{q: unbound, guest: &fakeGuestLookup{err: errors.New("db down")}}
		if _, err := r.ResolveSender(context.Background(), inst, msg); err == nil || errors.Is(err, engine.ErrSenderUnbound) {
			t.Fatalf("err=%v", err)
		}
	})
}

type captureZaloSession struct {
	startIn  engine.StartSessionInput
	appendIn engine.AppendInput
	bindIn   engine.BindMediaInput
}

func (f *captureZaloSession) EnsureSession(context.Context, engine.EnsureSessionInput) (pgtype.UUID, error) {
	return pgtype.UUID{}, nil
}
func (f *captureZaloSession) StartSession(_ context.Context, in engine.StartSessionInput) (engine.StartSessionResult, error) {
	f.startIn = in
	return engine.StartSessionResult{}, nil
}
func (f *captureZaloSession) MarkPendingFresh(context.Context, pgtype.UUID, string) error { return nil }
func (f *captureZaloSession) AppendUserMessage(_ context.Context, in engine.AppendInput) (engine.AppendResult, error) {
	f.appendIn = in
	return engine.AppendResult{}, nil
}
func (f *captureZaloSession) BindMediaRefs(_ context.Context, in engine.BindMediaInput) error {
	f.bindIn = in
	return nil
}

func TestZaloSessionBinderForwardsGuestGenerationAndUploader(t *testing.T) {
	s := &captureZaloSession{}
	b := &sessionBinder{session: s}
	msg := channel.InboundMessage{MessageID: "c:1", Source: channel.Source{ChatID: "c", ChatType: channel.ChatTypeP2P}}
	if _, err := b.StartSession(context.Background(), engine.StartSessionParams{Message: msg, GuestGeneration: 4}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.AppendMessage(context.Background(), engine.AppendParams{Message: msg, GuestGeneration: 5}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.BindMedia(context.Background(), engine.BindMediaParams{UploaderType: "guest"}); err != nil {
		t.Fatal(err)
	}
	if s.startIn.InitiatorGuestGeneration != 4 || s.appendIn.SenderGuestGeneration != 5 || s.bindIn.UploaderType != "guest" {
		t.Fatalf("start=%d append=%d uploader=%q", s.startIn.InitiatorGuestGeneration, s.appendIn.SenderGuestGeneration, s.bindIn.UploaderType)
	}
}

type fakeGuestActivity struct {
	active bool
	err    error
	calls  int
	// flipAfter makes the grant inactive after this many checks (0 = never).
	flipAfter int
}

func (f *fakeGuestActivity) Active(context.Context, pgtype.UUID, pgtype.UUID, int64) (bool, error) {
	f.calls++
	if f.flipAfter > 0 && f.calls > f.flipAfter {
		return false, nil
	}
	return f.active, f.err
}

func TestZaloMediaResolverFencesGuestUploads(t *testing.T) {
	inst := engine.ResolvedInstallation{ID: mediaTestUUID(1), WorkspaceID: mediaTestUUID(2)}
	guestID := engine.ResolvedIdentity{UserID: mediaTestUUID(9), Kind: engine.SenderGuest, GrantGeneration: 2}
	handler := func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(testPNG) }
	public := []netip.Addr{netip.MustParseAddr("8.8.8.8")}
	for name, tc := range map[string]struct {
		guest       guestActivity
		identity    engine.ResolvedIdentity
		wantUploads int
	}{
		"member needs no grant":      {nil, engine.ResolvedIdentity{Kind: engine.SenderMember}, 1},
		"active guest uploads":       {&fakeGuestActivity{active: true}, guestID, 1},
		"guest without service":      {nil, guestID, 0},
		"revoked guest":              {&fakeGuestActivity{}, guestID, 0},
		"grant check error":          {&fakeGuestActivity{active: true, err: errors.New("db")}, guestID, 0},
		"revoked during download":    {&fakeGuestActivity{active: true, flipAfter: 1}, guestID, 0},
		"guest with zero generation": {&fakeGuestActivity{active: true}, engine.ResolvedIdentity{UserID: mediaTestUUID(9), Kind: engine.SenderGuest}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			r, store, _, _, _ := testImageResolver(t, handler, public)
			r.guest = tc.guest
			got := r.ResolveMedia(context.Background(), inst, tc.identity, pgtype.UUID{}, mediaTestUUID(3), testImageMessage("https://example.com/i.png"))
			if store.uploads != tc.wantUploads || len(got.MediaRefs) != tc.wantUploads {
				t.Fatalf("uploads=%d refs=%d want %d", store.uploads, len(got.MediaRefs), tc.wantUploads)
			}
		})
	}
}

func guestDeliveryFixture(t *testing.T, guest guestActivity) (*Outbound, *fakeDeliveryDB, pgtype.UUID, *int) {
	t.Helper()
	sends := 0
	o, f, id, closeServer := deliveryFixture(t, func(w http.ResponseWriter, r *http.Request) { sends++; successReply(w, r) })
	t.Cleanup(closeServer)
	f.delivery.GuestShadowUserID = testUUID()
	f.delivery.GuestGrantGeneration = pgtype.Int8{Int64: 2, Valid: true}
	if guest != nil {
		o.guest = guest
	}
	return o, f, id, &sends
}

func TestZaloOutboundGuestGrantFencesEverySend(t *testing.T) {
	t.Run("active guest delivers", func(t *testing.T) {
		guest := &fakeGuestActivity{active: true}
		o, f, id, sends := guestDeliveryFixture(t, guest)
		if err := o.deliverTask(context.Background(), id); err != nil {
			t.Fatal(err)
		}
		if *sends != 1 || f.turn.Phase != "settled" || guest.calls < 3 {
			t.Fatalf("sends=%d phase=%s checks=%d", *sends, f.turn.Phase, guest.calls)
		}
	})
	for name, guest := range map[string]guestActivity{
		"no guest service": nil,
		"revoked grant":    &fakeGuestActivity{},
	} {
		t.Run(name, func(t *testing.T) {
			o, f, id, sends := guestDeliveryFixture(t, guest)
			if err := o.deliverTask(context.Background(), id); err != nil {
				t.Fatal(err)
			}
			if *sends != 0 || f.turn.Phase != "settled" || f.turn.OwnerToken.Valid {
				t.Fatalf("sends=%d phase=%s; an inactive guest turn must settle without sending", *sends, f.turn.Phase)
			}
		})
	}
	t.Run("partial fence never delivers as member", func(t *testing.T) {
		o, f, id, sends := guestDeliveryFixture(t, &fakeGuestActivity{active: true})
		f.delivery.GuestGrantGeneration = pgtype.Int8{}
		if err := o.deliverTask(context.Background(), id); err != nil {
			t.Fatal(err)
		}
		if *sends != 0 {
			t.Fatalf("sends=%d", *sends)
		}
	})
	t.Run("re-pair between chunks stops the next chunk", func(t *testing.T) {
		// Checks per chunk: deliverTask (1), staleReason, pre-call. Flip after
		// the first chunk's checks so chunk two is never sent.
		guest := &fakeGuestActivity{active: true, flipAfter: 3}
		o, f, id, sends := guestDeliveryFixture(t, guest)
		f.message.Content = repeatRunes('x', maxMessageRunes+10)
		if err := o.deliverTask(context.Background(), id); err != nil {
			t.Fatal(err)
		}
		if *sends != 1 || f.turn.Phase != "settled" {
			t.Fatalf("sends=%d phase=%s", *sends, f.turn.Phase)
		}
	})
	t.Run("grant check error defers without sending", func(t *testing.T) {
		o, _, id, sends := guestDeliveryFixture(t, &fakeGuestActivity{err: errors.New("db")})
		if err := o.deliverTask(context.Background(), id); err == nil || *sends != 0 {
			t.Fatalf("err=%v sends=%d", err, *sends)
		}
	})
}

func repeatRunes(r rune, n int) string {
	out := make([]rune, n)
	for i := range out {
		out[i] = r
	}
	return string(out)
}
