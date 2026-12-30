package engine

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/service"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// memberOnlyTasks exposes only the member task contract, like an adapter that
// predates channel guests.
type memberOnlyTasks struct{ TaskEnqueuer }

// guestTasks adds the guest task contract to fakeTasks.
type guestTasks struct {
	*fakeTasks
	prepareErr   error
	enqueueErr   error
	fenceActive  bool
	fenceErr     error
	preparedWith service.GuestTaskFence
	enqueuedWith service.GuestTaskFence
}

func (g *guestTasks) PrepareGuestChatTaskEnqueue(_ context.Context, _ pgtype.UUID, fence service.GuestTaskFence) (service.PreparedChatTaskEnqueue, error) {
	g.preparedWith = fence
	return service.PreparedChatTaskEnqueue{}, g.prepareErr
}

func (g *guestTasks) EnqueuePreparedGuestChannelChatTaskInTx(_ context.Context, _ pgx.Tx, _ db.ChatSession, fence service.GuestTaskFence, _ service.PreparedChatTaskEnqueue) (db.AgentTaskQueue, error) {
	g.enqueuedWith = fence
	return db.AgentTaskQueue{}, g.enqueueErr
}

func (g *guestTasks) EnqueueGuestChannelChatTask(_ context.Context, _ db.ChatSession, fence service.GuestTaskFence, _ bool, _ int64, _ pgtype.UUID, _ int64) (db.AgentTaskQueue, error) {
	g.enqueuedWith = fence
	return db.AgentTaskQueue{}, g.enqueueErr
}

func (g *guestTasks) GuestTaskFenceActive(context.Context, service.GuestTaskFence) (bool, error) {
	return g.fenceActive, g.fenceErr
}

func guestTestIdentity(generation int64) (ResolvedInstallation, ResolvedIdentity) {
	return ResolvedInstallation{ID: uid(10), AgentID: uid(11)},
		ResolvedIdentity{UserID: uid(12), Kind: SenderGuest, GrantGeneration: generation}
}

func TestSenderMayInvoke(t *testing.T) {
	telegramMsg := channel.InboundMessage{Source: channel.Source{ChannelType: "telegram"}}
	larkMsg := channel.InboundMessage{Source: channel.Source{ChannelType: "lark"}}
	inst, guest := guestTestIdentity(3)
	member := ResolvedIdentity{UserID: uid(13), Kind: SenderMember}

	for _, tc := range []struct {
		name     string
		tasks    TaskEnqueuer
		msg      channel.InboundMessage
		identity ResolvedIdentity
		want     bool
		checks   int
	}{
		{"member follows the member policy", &fakeTasks{}, telegramMsg, member, true, 0},
		{"denied member", &fakeTasks{denyInvoke: true}, telegramMsg, member, false, 0},
		{"guest follows the guest policy", &fakeTasks{}, telegramMsg, guest, true, 1},
		{"guest refused by the guest policy", &fakeTasks{denyGuestInvoke: true}, telegramMsg, guest, false, 1},
		{"guest without a grant generation", &fakeTasks{}, telegramMsg, ResolvedIdentity{UserID: uid(12), Kind: SenderGuest}, false, 0},
		{"guest on a channel without guests", &fakeTasks{}, larkMsg, guest, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &Router{tasks: tc.tasks}
			got, err := r.senderMayInvoke(context.Background(), tc.msg, inst, tc.identity)
			if err != nil || got != tc.want {
				t.Fatalf("senderMayInvoke = (%v, %v), want (%v, nil)", got, err, tc.want)
			}
			if checks := tc.tasks.(*fakeTasks).guestInvokeChecks; checks != tc.checks {
				t.Fatalf("guest policy checks = %d, want %d", checks, tc.checks)
			}
		})
	}

	t.Run("guest with a task layer that cannot answer", func(t *testing.T) {
		r := &Router{tasks: memberOnlyTasks{&fakeTasks{}}}
		if got, err := r.senderMayInvoke(context.Background(), telegramMsg, inst, guest); got || err != nil {
			t.Fatalf("senderMayInvoke = (%v, %v), want (false, nil)", got, err)
		}
	})
	t.Run("guest policy lookup error is not a denial", func(t *testing.T) {
		lookupErr := errors.New("policy unavailable")
		r := &Router{tasks: &fakeTasks{guestInvokeErr: lookupErr}}
		if _, err := r.senderMayInvoke(context.Background(), telegramMsg, inst, guest); !errors.Is(err, lookupErr) {
			t.Fatalf("err = %v, want %v", err, lookupErr)
		}
	})
}

func TestGuestSentMemberCommand(t *testing.T) {
	_, guest := guestTestIdentity(3)
	issue := channel.InboundMessage{CommandText: "/issue fix the build"}
	if !guestSentMemberCommand(issue, guest) {
		t.Fatal("guest /issue was not treated as a member-only command")
	}
	if guestSentMemberCommand(issue, ResolvedIdentity{Kind: SenderMember}) {
		t.Fatal("member /issue was refused")
	}
	if guestSentMemberCommand(channel.InboundMessage{CommandText: "hello"}, guest) {
		t.Fatal("guest chat text was treated as a command")
	}
}

func TestPrepareStartedRunKeepsGuestErrors(t *testing.T) {
	inst, guest := guestTestIdentity(3)
	t.Run("missing guest contract is reported unwrapped", func(t *testing.T) {
		r := &Router{tasks: memberOnlyTasks{&fakeTasks{}}}
		if _, err := r.prepareStartedRun(context.Background(), inst, guest); err != service.ErrGuestGrantInactive {
			t.Fatalf("err = %v, want ErrGuestGrantInactive itself", err)
		}
	})
	t.Run("guest prepare failure is wrapped", func(t *testing.T) {
		tasks := &guestTasks{fakeTasks: &fakeTasks{}, prepareErr: service.ErrGuestAgentNotShared}
		r := &Router{tasks: tasks}
		_, err := r.prepareStartedRun(context.Background(), inst, guest)
		if !errors.Is(err, service.ErrGuestAgentNotShared) || !strings.HasPrefix(err.Error(), "prepare started chat task: ") {
			t.Fatalf("err = %v, want wrapped ErrGuestAgentNotShared", err)
		}
		if want := (service.GuestTaskFence{InstallationID: inst.ID, ShadowUserID: guest.UserID, Generation: 3}); tasks.preparedWith != want {
			t.Fatalf("prepared with %+v, want %+v", tasks.preparedWith, want)
		}
	})
	t.Run("member prepare uses the member contract", func(t *testing.T) {
		tasks := &guestTasks{fakeTasks: &fakeTasks{}}
		r := &Router{tasks: tasks}
		if _, err := r.prepareStartedRun(context.Background(), inst, ResolvedIdentity{UserID: uid(13), Kind: SenderMember}); err != nil {
			t.Fatalf("member prepare: %v", err)
		}
		if !tasks.fakeTasks.prepared || tasks.preparedWith.Valid() {
			t.Fatalf("member prepare went through the guest contract: %+v", tasks.preparedWith)
		}
	})
}

func TestEnqueueChatRunUsesTheScheduledTrustClass(t *testing.T) {
	inst, guest := guestTestIdentity(3)
	fence := guestFence(inst, guest)

	t.Run("guest run is enqueued with its fence", func(t *testing.T) {
		tasks := &guestTasks{fakeTasks: &fakeTasks{}}
		r := &Router{tasks: tasks}
		if _, err := r.enqueueChatRun(context.Background(), db.ChatSession{}, guest.UserID, fence, false, 1, uid(1), 1); err != nil {
			t.Fatalf("guest enqueue: %v", err)
		}
		if tasks.enqueuedWith != fence || tasks.fakeTasks.called {
			t.Fatalf("guest run enqueued with %+v (member path called=%v), want %+v", tasks.enqueuedWith, tasks.fakeTasks.called, fence)
		}
	})
	t.Run("guest run without a guest contract is refused", func(t *testing.T) {
		r := &Router{tasks: memberOnlyTasks{&fakeTasks{}}}
		if _, err := r.enqueueChatRun(context.Background(), db.ChatSession{}, guest.UserID, fence, false, 1, uid(1), 1); !errors.Is(err, service.ErrGuestGrantInactive) {
			t.Fatalf("err = %v, want ErrGuestGrantInactive", err)
		}
	})
	t.Run("member run uses the member contract", func(t *testing.T) {
		tasks := &guestTasks{fakeTasks: &fakeTasks{}}
		r := &Router{tasks: tasks}
		if _, err := r.enqueueChatRun(context.Background(), db.ChatSession{}, uid(13), service.GuestTaskFence{}, false, 1, uid(1), 1); err != nil {
			t.Fatalf("member enqueue: %v", err)
		}
		if !tasks.fakeTasks.called || tasks.enqueuedWith.Valid() {
			t.Fatal("member run did not use the member contract")
		}
	})
	if !guestRunRefused(service.ErrGuestGrantInactive) || !guestRunRefused(service.ErrGuestAgentNotShared) || guestRunRefused(errors.New("boom")) {
		t.Fatal("guestRunRefused does not match the guest refusal errors")
	}
}

func TestMediaUploaderType(t *testing.T) {
	inst, guest := guestTestIdentity(3)
	for _, tc := range []struct {
		name     string
		tasks    TaskEnqueuer
		identity ResolvedIdentity
		wantType string
		wantBind bool
	}{
		{"member", &fakeTasks{}, ResolvedIdentity{UserID: uid(13), Kind: SenderMember}, "member", true},
		{"guest with an active grant", &guestTasks{fakeTasks: &fakeTasks{}, fenceActive: true}, guest, "guest", true},
		{"guest with an inactive grant", &guestTasks{fakeTasks: &fakeTasks{}}, guest, "", false},
		{"guest whose grant cannot be checked", &guestTasks{fakeTasks: &fakeTasks{}, fenceActive: true, fenceErr: errors.New("db down")}, guest, "", false},
		{"guest with a task layer that cannot check", memberOnlyTasks{&fakeTasks{}}, guest, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &Router{tasks: tc.tasks}
			gotType, gotBind := r.mediaUploaderType(context.Background(), inst, tc.identity)
			if gotType != tc.wantType || gotBind != tc.wantBind {
				t.Fatalf("mediaUploaderType = (%q, %v), want (%q, %v)", gotType, gotBind, tc.wantType, tc.wantBind)
			}
		})
	}
}
