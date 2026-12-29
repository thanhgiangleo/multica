package telegram

import (
	"context"
	"errors"
	"strings"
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
	member     db.Member
	memberErr  error
	agent      db.Agent
	agentErr   error
	targets    []db.AgentInvocationTarget
	targetsErr error
}

func (f fakeIdentityQueries) GetChannelUserBindingByUserID(context.Context, db.GetChannelUserBindingByUserIDParams) (db.ChannelUserBinding, error) {
	return f.binding, f.bindingErr
}

func (f fakeIdentityQueries) GetMemberByUserAndWorkspace(context.Context, db.GetMemberByUserAndWorkspaceParams) (db.Member, error) {
	return f.member, f.memberErr
}

func (f fakeIdentityQueries) GetAgentInWorkspace(context.Context, db.GetAgentInWorkspaceParams) (db.Agent, error) {
	return f.agent, f.agentErr
}

func (f fakeIdentityQueries) ListAgentInvocationTargets(context.Context, pgtype.UUID) ([]db.AgentInvocationTarget, error) {
	return f.targets, f.targetsErr
}

func TestTelegramIdentityResolverRechecksMembershipAndMemberAllowList(t *testing.T) {
	userID := telegramTestUUID(3)
	workspaceID := telegramTestUUID(2)
	agentID := telegramTestUUID(4)
	inst := engine.ResolvedInstallation{ID: telegramTestUUID(1), WorkspaceID: workspaceID, AgentID: agentID}
	msg := channel.InboundMessage{Source: channel.Source{ChatType: channel.ChatTypeGroup, SenderID: "42"}}

	base := fakeIdentityQueries{
		binding: db.ChannelUserBinding{MulticaUserID: userID},
		member:  db.Member{UserID: userID, Role: "member"},
		agent:   db.Agent{ID: agentID, OwnerID: telegramTestUUID(9), PermissionMode: "public_to"},
		targets: []db.AgentInvocationTarget{{TargetType: "member", TargetID: userID}},
	}

	identity, err := (&identityResolver{q: base}).ResolveSender(context.Background(), inst, msg)
	if err != nil || identity.UserID != userID {
		t.Fatalf("allow-listed identity = %+v, err = %v", identity, err)
	}

	removedMember := base
	removedMember.memberErr = pgx.ErrNoRows
	if _, err := (&identityResolver{q: removedMember}).ResolveSender(context.Background(), inst, msg); !errors.Is(err, engine.ErrSenderNotMember) {
		t.Fatalf("removed workspace member: want ErrSenderNotMember, got %v", err)
	}

	removedTarget := base
	removedTarget.targets = nil
	if _, err := (&identityResolver{q: removedTarget}).ResolveSender(context.Background(), inst, msg); !errors.Is(err, engine.ErrSenderNotAllowed) {
		t.Fatalf("removed allow-list member: want ErrSenderNotAllowed, got %v", err)
	}

	flippedPrivate := base
	flippedPrivate.agent.PermissionMode = "private"
	if _, err := (&identityResolver{q: flippedPrivate}).ResolveSender(context.Background(), inst, msg); !errors.Is(err, engine.ErrSenderNotAllowed) {
		t.Fatalf("agent changed to private: want ErrSenderNotAllowed, got %v", err)
	}
}

func TestTelegramIdentityResolverAppliesAgentInvocationPolicy(t *testing.T) {
	userID := telegramTestUUID(3)
	agentID := telegramTestUUID(4)
	inst := engine.ResolvedInstallation{ID: telegramTestUUID(1), WorkspaceID: telegramTestUUID(2), AgentID: agentID}

	for _, chatType := range []channel.ChatType{channel.ChatTypeGroup, channel.ChatTypeP2P} {
		msg := channel.InboundMessage{Source: channel.Source{ChatType: chatType, SenderID: "42"}}
		for _, role := range []string{"owner", "admin", "member"} {
			r := &identityResolver{q: fakeIdentityQueries{
				binding: db.ChannelUserBinding{MulticaUserID: userID},
				member:  db.Member{UserID: userID, Role: role},
				agent:   db.Agent{ID: agentID, OwnerID: telegramTestUUID(9), PermissionMode: "private"},
			}}
			if _, err := r.ResolveSender(context.Background(), inst, msg); !errors.Is(err, engine.ErrSenderNotAllowed) {
				t.Fatalf("non-owner in %s with workspace role %q error = %v, want ErrSenderNotAllowed", chatType, role, err)
			}
		}

		r := &identityResolver{q: fakeIdentityQueries{
			binding: db.ChannelUserBinding{MulticaUserID: userID},
			member:  db.Member{UserID: userID, Role: "member"},
			agent:   db.Agent{ID: agentID, OwnerID: userID},
		}}
		identity, err := r.ResolveSender(context.Background(), inst, msg)
		if err != nil || identity.UserID != userID {
			t.Fatalf("agent-owner identity in %s = %+v, err = %v", chatType, identity, err)
		}

		workspacePublic := &identityResolver{q: fakeIdentityQueries{
			binding: db.ChannelUserBinding{MulticaUserID: userID},
			member:  db.Member{UserID: userID, Role: "member"},
			agent:   db.Agent{ID: agentID, OwnerID: telegramTestUUID(9), PermissionMode: "public_to"},
			targets: []db.AgentInvocationTarget{{TargetType: "workspace", TargetID: inst.WorkspaceID}},
		}}
		identity, err = workspacePublic.ResolveSender(context.Background(), inst, msg)
		if err != nil || identity.UserID != userID {
			t.Fatalf("workspace-public identity in %s = %+v, err = %v", chatType, identity, err)
		}
	}
}

func TestTelegramIdentityResolverRejectsOldNonOwnerBindingInPrivateChat(t *testing.T) {
	userID := telegramTestUUID(3)
	r := &identityResolver{q: fakeIdentityQueries{
		binding: db.ChannelUserBinding{MulticaUserID: userID},
		member:  db.Member{UserID: userID, Role: "member"},
		agent:   db.Agent{OwnerID: telegramTestUUID(9), PermissionMode: "private"},
	}}
	_, err := r.ResolveSender(context.Background(), engine.ResolvedInstallation{
		ID: telegramTestUUID(1), WorkspaceID: telegramTestUUID(2),
	}, channel.InboundMessage{Source: channel.Source{ChatType: channel.ChatTypeP2P, SenderID: "42"}})
	if !errors.Is(err, engine.ErrSenderNotAllowed) {
		t.Fatalf("old non-owner private binding: want ErrSenderNotAllowed, got %v", err)
	}
}

type captureChatSession struct {
	startIn  engine.StartSessionInput
	appendIn engine.AppendInput
	bindIn   engine.BindMediaInput
}

func (f *captureChatSession) EnsureSession(context.Context, engine.EnsureSessionInput) (pgtype.UUID, error) {
	return pgtype.UUID{}, nil
}

func (f *captureChatSession) StartSession(_ context.Context, in engine.StartSessionInput) (engine.StartSessionResult, error) {
	f.startIn = in
	return engine.StartSessionResult{SessionID: pgtype.UUID{Valid: true}}, nil
}

func (f *captureChatSession) MarkPendingFresh(context.Context, pgtype.UUID, string) error {
	return nil
}

func (f *captureChatSession) AppendUserMessage(_ context.Context, in engine.AppendInput) (engine.AppendResult, error) {
	f.appendIn = in
	return engine.AppendResult{}, nil
}

func (f *captureChatSession) BindMediaRefs(_ context.Context, in engine.BindMediaInput) error {
	f.bindIn = in
	return nil
}

// /issue's files go onto the issue it created: the binder hands the issue
// fields through.
func TestTelegramSessionBinder_BindMediaCarriesTheIssue(t *testing.T) {
	session := &captureChatSession{}
	binder := &sessionBinder{session: session}
	p := engine.BindMediaParams{
		IssueID:              pgtype.UUID{Bytes: [16]byte{1}, Valid: true},
		IssueCommandText:     "/issue broken page",
		IssueDescriptionBase: pgtype.Text{Valid: true},
		Body:                 "[Image]\n[Image]\n/issue broken page",
		MediaRefs:            []channel.MediaRef{{StorageKey: "first"}, {StorageKey: "second"}},
	}
	if _, err := binder.BindMedia(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	got := session.bindIn
	if got.IssueID != p.IssueID || got.Body != p.Body || got.IssueCommandText != p.IssueCommandText || got.IssueDescriptionBase != p.IssueDescriptionBase || len(got.MediaRefs) != 2 {
		t.Fatalf("bind input = %+v", got)
	}
}

func TestTelegramSessionBinder_AppendPreservesFreshContextIntent(t *testing.T) {
	session := &captureChatSession{}
	binder := &sessionBinder{session: session}

	if _, err := binder.AppendMessage(context.Background(), engine.AppendParams{
		Message: channel.InboundMessage{
			MessageID:  "-100200:10",
			Text:       "summarize this",
			ForceFresh: true,
			Source: channel.Source{
				ChatID:   "-100200",
				ChatType: channel.ChatTypeGroup,
				ThreadID: "42",
			},
		},
	}); err != nil {
		t.Fatalf("AppendMessage: %v", err)
	}

	if !session.appendIn.ForceFresh {
		t.Fatal("AppendUserMessage lost ForceFresh; /clear <message> would remain in the previous context generation")
	}
}

func TestTelegramSessionBinder_StartSessionPreservesRouteAndFirstTurn(t *testing.T) {
	session := &captureChatSession{}
	binder := &sessionBinder{session: session}

	result, err := binder.StartSession(context.Background(), engine.StartSessionParams{
		Creator: telegramTestUUID(6),
		Sender:  telegramTestUUID(7),
		Message: channel.InboundMessage{
			MessageID:   "-100200:10",
			Text:        "summarize this",
			CommandText: "current instruction",
			Source: channel.Source{
				ChatID:   "-100200",
				ChatType: channel.ChatTypeGroup,
				ThreadID: "42",
			},
		},
		PersistMessage:         true,
		HistoryBoundaryPending: true,
	})
	if err != nil {
		t.Fatalf("StartSession: %v", err)
	}

	if !result.SessionID.Valid {
		t.Fatal("StartSession result lost session id")
	}
	if got := session.startIn.BindingKey; got != "-100200:42" {
		t.Fatalf("BindingKey = %q, want forum-topic route", got)
	}
	if got := session.startIn.ThreadID; got != "42" {
		t.Fatalf("ThreadID = %q, want reply topic", got)
	}
	if got := session.startIn.Body; got != "summarize this" {
		t.Fatalf("Body = %q, want first /new turn", got)
	}
	if session.startIn.CommandText != "current instruction" {
		t.Fatalf("CommandText = %q", session.startIn.CommandText)
	}
	if !session.startIn.PersistMessage || !session.startIn.HistoryBoundaryPending {
		t.Fatalf("start flags = persist:%t history:%t, want both true", session.startIn.PersistMessage, session.startIn.HistoryBoundaryPending)
	}
	if session.startIn.Sender != telegramTestUUID(6) || session.startIn.Initiator != telegramTestUUID(7) {
		t.Fatalf("creator/initiator mapping wrong: %+v", session.startIn)
	}
}

func TestTelegramQuotedTitleSourceReachesSession(t *testing.T) {
	for _, start := range []bool{false, true} {
		t.Run(map[bool]string{false: "append", true: "new"}[start], func(t *testing.T) {
			command := "Compare alternatives"
			if start {
				command = "/new " + command
			}
			msg, ok := inboundFromUpdate(Update{UpdateID: 1, Message: &Message{MessageID: 10, From: &User{ID: 111, FirstName: "Grace"}, Chat: Chat{ID: -100200, Type: "supergroup"}, Text: "@my_bot " + command, ReplyToMessage: &Message{MessageID: 9, From: &User{ID: 222, FirstName: "Ada"}, Text: "Old unrelated discussion"}}}, 999, "my_bot")
			if !ok || !msg.AddressedToBot {
				t.Fatal("quoted request was not accepted")
			}
			if !strings.Contains(msg.Text, "Old unrelated discussion") || !strings.Contains(msg.Text, "Compare alternatives") {
				t.Fatalf("producer body=%q", msg.Text)
			}
			session := &captureChatSession{}
			binder := &sessionBinder{session: session}
			if start {
				msg.CommandText, _ = engine.ParseNewChatCommand(msg.CommandText)
				if _, err := binder.StartSession(context.Background(), engine.StartSessionParams{Message: msg, PersistMessage: true}); err != nil {
					t.Fatal(err)
				}
				if session.startIn.CommandText != "Compare alternatives" || session.startIn.Body != msg.Text {
					t.Fatalf("start instruction/context=%q/%q", session.startIn.CommandText, session.startIn.Body)
				}
			} else {
				if _, err := binder.AppendMessage(context.Background(), engine.AppendParams{Message: msg}); err != nil {
					t.Fatal(err)
				}
				if session.appendIn.CommandText != "Compare alternatives" || session.appendIn.Body != msg.Text {
					t.Fatalf("append instruction/context=%q/%q", session.appendIn.CommandText, session.appendIn.Body)
				}
			}
		})
	}
}

type guestLookupStub struct {
	grant db.TelegramGuestGrant
	err   error
	calls int
}

func (g *guestLookupStub) ResolveGuest(_ context.Context, _ pgtype.UUID, _ string) (db.TelegramGuestGrant, error) {
	g.calls++
	return g.grant, g.err
}

func TestGuestResolverMemberBindingWinsAndMissingBindingFallsBack(t *testing.T) {
	guest := &guestLookupStub{grant: db.TelegramGuestGrant{ShadowUserID: telegramTestUUID(7), WorkspaceID: telegramTestUUID(2), AgentID: telegramTestUUID(3), GrantGeneration: 3}}
	inst := engine.ResolvedInstallation{ID: telegramTestUUID(1), AgentID: telegramTestUUID(3), WorkspaceID: telegramTestUUID(2), Active: true}
	msg := channel.InboundMessage{Source: channel.Source{SenderID: "44", ChatType: channel.ChatTypeP2P}}
	memberMissing := fakeIdentityQueries{bindingErr: pgx.ErrNoRows}
	got, err := (&identityResolver{q: memberMissing, guest: guest}).ResolveSender(context.Background(), inst, msg)
	if err != nil || got.UserID != guest.grant.ShadowUserID || got.Kind != engine.SenderGuest || got.GrantGeneration != 3 {
		t.Fatalf("guest = %+v, err = %v", got, err)
	}
	boundButRemoved := memberMissing
	boundButRemoved.bindingErr = nil
	boundButRemoved.memberErr = pgx.ErrNoRows
	_, err = (&identityResolver{q: boundButRemoved, guest: guest}).ResolveSender(context.Background(), inst, msg)
	if !errors.Is(err, engine.ErrSenderNotMember) || guest.calls != 1 {
		t.Fatalf("member binding fell through: err=%v lookups=%d", err, guest.calls)
	}
}
