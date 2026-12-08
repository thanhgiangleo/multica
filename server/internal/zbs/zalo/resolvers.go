package zalo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	"github.com/multica-ai/multica/server/internal/zbs/senderpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
	"github.com/multica-ai/multica/server/pkg/dbid"
)

// This file is the Zalo ResolverSet: the platform-specific seams the
// channel-agnostic engine.Router runs the inbound pipeline through. Built
// entirely on the generic channel_* queries plus the shared engine.ChatSession
// — no new query, no schema change — mirroring slack/resolvers.go.

// originZaloChat is the issue.origin_type label for issues created via the
// Zalo /issue command.
const originZaloChat = "zalo_chat"

// NewZaloResolverSet assembles the Zalo ResolverSet. A nil replier disables
// outbound verdict notices, a nil typing notifier disables the typing action,
// and a nil media resolver keeps image messages out of the agent prompt.
func NewZaloResolverSet(q *db.Queries, tx engine.TxStarter, replier engine.OutboundReplier, typing engine.TypingNotifier, media engine.MediaResolver, guests ...*GuestService) engine.ResolverSet {
	identity := &identityResolver{q: q}
	// Avoid storing a typed nil in the interface: a nil service means no guest
	// rollout, never a guest lookup that panics.
	if len(guests) > 0 && guests[0] != nil {
		identity.guest = guests[0]
	}
	return engine.ResolverSet{
		Installation: &installationResolver{q: q},
		Identity:     identity,
		Dedup:        &deduper{q: q, tx: tx},
		Session: &sessionBinder{session: engine.NewChatSession(q, tx, TypeZalo, engine.SessionTitles{
			Group:    "Zalo group",
			Direct:   "Zalo direct message",
			Fallback: "Zalo chat",
		})},

		Audit:   &auditor{q: q},
		Replier: replier,
		Typing:  typing,
		Media:   media,

		OriginType: originZaloChat,
	}
}

var (
	_ engine.InstallationResolver = (*installationResolver)(nil)
	_ engine.IdentityResolver     = (*identityResolver)(nil)
	_ engine.Deduper              = (*deduper)(nil)
	_ engine.SessionBinder        = (*sessionBinder)(nil)
	_ engine.Auditor              = (*auditor)(nil)
)

// zaloBindingConfig is the opaque outbound routing persisted on the chat
// binding's config: the real chat id survives even when the binding key is a
// chat id.
type zaloBindingConfig struct {
	ChatID string `json:"chat_id"`
}

// zaloSessionRouting derives the session-isolation key, the binding
// config, and the reply thread from one inbound message. Direct and group chats
// each bind to one session keyed by chat id.
func zaloSessionRouting(msg channel.InboundMessage) (bindingKey string, config []byte, replyThread string) {
	chatID := msg.Source.ChatID
	cfg, _ := json.Marshal(zaloBindingConfig{ChatID: chatID})
	return chatID, cfg, ""
}

func decodeZaloRaw(msg channel.InboundMessage) (zaloRawEvent, error) {
	var raw zaloRawEvent
	if len(msg.Raw) == 0 {
		return zaloRawEvent{}, errors.New("zalo: inbound message Raw is empty")
	}
	if err := json.Unmarshal(msg.Raw, &raw); err != nil {
		return zaloRawEvent{}, fmt.Errorf("decode zalo inbound raw: %w", err)
	}
	return raw, nil
}

func nullText(s string) pgtype.Text {
	if s == "" {
		return pgtype.Text{}
	}
	return pgtype.Text{String: s, Valid: true}
}

// ---- installation routing ----

type installationResolver struct{ q *db.Queries }

func (r *installationResolver) ResolveInstallation(ctx context.Context, msg channel.InboundMessage) (engine.ResolvedInstallation, error) {
	raw, err := decodeZaloRaw(msg)
	if err != nil {
		return engine.ResolvedInstallation{}, err
	}
	inst, err := r.q.GetChannelInstallationByAppID(ctx, db.GetChannelInstallationByAppIDParams{
		ChannelType: string(TypeZalo),
		// Route by the bot id: each polling loop serves exactly one bot, and the
		// (channel_type, app_id) unique index maps it to its installation.
		AppID: raw.BotID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return engine.ResolvedInstallation{}, engine.ErrInstallationNotFound
		}
		return engine.ResolvedInstallation{}, err
	}
	// A polling loop built from a superseded config must not route into the
	// current installation; the supervisor tears that loop down eventually.
	if raw.Generation != "" && raw.Generation != installGeneration(inst.Config) {
		return engine.ResolvedInstallation{}, engine.ErrInstallationNotFound
	}
	return engine.ResolvedInstallation{
		ID:              inst.ID,
		WorkspaceID:     inst.WorkspaceID,
		AgentID:         inst.AgentID,
		InstallerUserID: inst.InstallerUserID,
		Active:          inst.Status == "active",
		Platform:        inst,
	}, nil
}

// ---- identity ----

type identityQueries interface {
	GetChannelUserBindingByUserID(context.Context, db.GetChannelUserBindingByUserIDParams) (db.ChannelUserBinding, error)
	GetMemberByUserAndWorkspace(context.Context, db.GetMemberByUserAndWorkspaceParams) (db.Member, error)
	GetAgentInWorkspace(context.Context, db.GetAgentInWorkspaceParams) (db.Agent, error)
	ListAgentInvocationTargets(context.Context, pgtype.UUID) ([]db.AgentInvocationTarget, error)
}

type guestLookup interface {
	ResolveGuest(context.Context, pgtype.UUID, string) (db.ZaloGuestGrant, error)
}

type identityResolver struct {
	q     identityQueries
	guest guestLookup
}

func (r *identityResolver) ResolveSender(ctx context.Context, inst engine.ResolvedInstallation, msg channel.InboundMessage) (engine.ResolvedIdentity, error) {
	binding, err := r.q.GetChannelUserBindingByUserID(ctx, db.GetChannelUserBindingByUserIDParams{
		InstallationID: inst.ID,
		ChannelUserID:  msg.Source.SenderID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			if r.guest == nil {
				return engine.ResolvedIdentity{}, engine.ErrSenderUnbound
			}
			grant, guestErr := r.guest.ResolveGuest(ctx, inst.ID, msg.Source.SenderID)
			if errors.Is(guestErr, pgx.ErrNoRows) {
				return engine.ResolvedIdentity{}, engine.ErrSenderUnbound
			}
			if errors.Is(guestErr, ErrGuestInviteInvalid) {
				return engine.ResolvedIdentity{}, engine.ErrSenderNotAllowed
			}
			if guestErr != nil {
				return engine.ResolvedIdentity{}, guestErr
			}
			if !inst.Active || grant.WorkspaceID != inst.WorkspaceID || grant.AgentID != inst.AgentID || !grant.ShadowUserID.Valid || grant.GrantGeneration <= 0 {
				return engine.ResolvedIdentity{}, engine.ErrSenderNotAllowed
			}
			return engine.ResolvedIdentity{UserID: grant.ShadowUserID, Kind: engine.SenderGuest, GrantGeneration: grant.GrantGeneration}, nil
		}
		return engine.ResolvedIdentity{}, err
	}
	// Binding existence no longer proves membership (no FK); re-check.
	_, err = r.q.GetMemberByUserAndWorkspace(ctx, db.GetMemberByUserAndWorkspaceParams{
		UserID:      binding.MulticaUserID,
		WorkspaceID: inst.WorkspaceID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return engine.ResolvedIdentity{}, engine.ErrSenderNotMember
		}
		return engine.ResolvedIdentity{}, err
	}
	agent, err := r.q.GetAgentInWorkspace(ctx, db.GetAgentInWorkspaceParams{
		ID: inst.AgentID, WorkspaceID: inst.WorkspaceID,
	})
	if err != nil {
		return engine.ResolvedIdentity{}, err
	}
	targets, err := r.q.ListAgentInvocationTargets(ctx, agent.ID)
	if err != nil && agent.PermissionMode == "public_to" {
		return engine.ResolvedIdentity{}, err
	}
	if !senderpolicy.MemberMayInvoke(agent, targets, binding.MulticaUserID, inst.WorkspaceID) {
		return engine.ResolvedIdentity{}, engine.ErrSenderNotAllowed
	}
	return engine.ResolvedIdentity{UserID: binding.MulticaUserID, Kind: engine.SenderMember}, nil
}

// ---- dedup ----

type dedupQueries interface {
	ClaimChannelInboundDedup(context.Context, db.ClaimChannelInboundDedupParams) (db.ChannelInboundMessageDedup, error)
	MarkChannelInboundDedupProcessed(context.Context, db.MarkChannelInboundDedupProcessedParams) (int64, error)
	ReleaseChannelInboundDedup(context.Context, db.ReleaseChannelInboundDedupParams) (int64, error)
}

// errDedupInFlight keeps an inbox row retryable while a previous claim is
// still unexpired. Treating it as a duplicate would mark an unlanded update
// delivered if releasing the earlier failed claim did not commit.
var errDedupInFlight = errors.New("zalo: inbound dedup claim still in flight")

type deduper struct {
	q  dedupQueries
	tx engine.TxStarter
}

func (r *deduper) Claim(ctx context.Context, installationID pgtype.UUID, messageID string) (pgtype.UUID, error) {
	claim, err := r.q.ClaimChannelInboundDedup(ctx, db.ClaimChannelInboundDedupParams{
		InstallationID: installationID,
		MessageID:      messageID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			processed, err := r.isProcessed(ctx, installationID, messageID)
			if err != nil {
				return pgtype.UUID{}, err
			}
			if !processed {
				return pgtype.UUID{}, errDedupInFlight
			}
			return pgtype.UUID{}, engine.ErrDuplicate
		}
		return pgtype.UUID{}, err
	}
	return claim.ClaimToken, nil
}

func (r *deduper) isProcessed(ctx context.Context, installationID pgtype.UUID, messageID string) (bool, error) {
	if r.tx == nil {
		return false, errors.New("zalo: dedup state reader unavailable")
	}
	tx, err := r.tx.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()
	var processed bool
	err = tx.QueryRow(ctx, `SELECT processed_at IS NOT NULL FROM channel_inbound_message_dedup
		WHERE installation_id = $1 AND message_id = $2`, installationID, messageID).Scan(&processed)
	if errors.Is(err, pgx.ErrNoRows) {
		// Released or purged between statements; retry rather than drop.
		return false, nil
	}
	return processed, err
}

func (r *deduper) Mark(ctx context.Context, installationID pgtype.UUID, messageID string, claimToken pgtype.UUID) error {
	_, err := r.q.MarkChannelInboundDedupProcessed(ctx, db.MarkChannelInboundDedupProcessedParams{
		InstallationID: installationID,
		MessageID:      messageID,
		ClaimToken:     claimToken,
	})
	return err
}

func (r *deduper) Release(ctx context.Context, installationID pgtype.UUID, messageID string, claimToken pgtype.UUID) error {
	_, err := r.q.ReleaseChannelInboundDedup(ctx, db.ReleaseChannelInboundDedupParams{
		InstallationID: installationID,
		MessageID:      messageID,
		ClaimToken:     claimToken,
	})
	return err
}

// ---- session bind / append ----

// chatSession is the shared engine session surface used by the Zalo
// adapter. Keeping the adapter behind this narrow seam makes its parameter
// mapping testable without a database.
type chatSession interface {
	EnsureSession(ctx context.Context, in engine.EnsureSessionInput) (pgtype.UUID, error)
	StartSession(ctx context.Context, in engine.StartSessionInput) (engine.StartSessionResult, error)
	MarkPendingFresh(ctx context.Context, sessionID pgtype.UUID, messageID string) error
	AppendUserMessage(ctx context.Context, in engine.AppendInput) (engine.AppendResult, error)
	BindMediaRefs(ctx context.Context, in engine.BindMediaInput) error
}

type sessionBinder struct{ session chatSession }

func (r *sessionBinder) EnsureSession(ctx context.Context, p engine.EnsureSessionParams) (pgtype.UUID, error) {
	bindingKey, config, _ := zaloSessionRouting(p.Message)
	return r.session.EnsureSession(ctx, engine.EnsureSessionInput{
		WorkspaceID:    p.Installation.WorkspaceID,
		AgentID:        p.Installation.AgentID,
		InstallationID: p.Installation.ID,
		Sender:         p.Sender,
		BindingKey:     bindingKey,
		BindingConfig:  config,
		ChatType:       p.Message.Source.ChatType,
	})
}

func (r *sessionBinder) StartSession(ctx context.Context, p engine.StartSessionParams) (engine.StartSessionResult, error) {
	bindingKey, config, replyThread := zaloSessionRouting(p.Message)
	result, err := r.session.StartSession(ctx, engine.StartSessionInput{
		EnsureSessionInput: engine.EnsureSessionInput{
			WorkspaceID: p.Installation.WorkspaceID, AgentID: p.Installation.AgentID,
			InstallationID: p.Installation.ID, Sender: p.Creator,
			BindingKey: bindingKey, BindingConfig: config, ChatType: p.Message.Source.ChatType,
		},
		Initiator: p.Sender, InitiatorGuestGeneration: p.GuestGeneration,
		Body: p.Message.Text, CommandText: p.Message.CommandText, MessageID: p.Message.MessageID, ThreadID: replyThread,
		SenderExternalID: p.Message.Source.SenderID, SenderDisplayName: p.Message.Source.SenderName,
		ClaimToken: p.ClaimToken, MediaPendingSeconds: p.MediaPendingSeconds,
		PersistMessage: p.PersistMessage, HistoryBoundaryPending: p.HistoryBoundaryPending,
		BeforeCommit: p.BeforeCommit,
	})
	return engine.StartSessionResult{
		SessionID: result.SessionID, BindingID: result.BindingID,
		RouteRevision: result.RouteRevision, Append: result.Append,
	}, err
}

func (r *sessionBinder) MarkPendingFresh(ctx context.Context, sessionID pgtype.UUID, messageID string) error {
	return r.session.MarkPendingFresh(ctx, sessionID, messageID)
}

func (r *sessionBinder) AppendMessage(ctx context.Context, p engine.AppendParams) (engine.AppendResult, error) {
	_, _, replyThread := zaloSessionRouting(p.Message)
	commandText := p.Message.CommandText
	if commandText == "" {
		commandText = p.Message.Text
	}
	return r.session.AppendUserMessage(ctx, engine.AppendInput{
		SessionID:             p.SessionID,
		Sender:                p.Sender,
		InstallationID:        p.InstallationID,
		Body:                  p.Message.Text,
		CommandText:           commandText,
		MessageID:             p.Message.MessageID,
		ThreadID:              replyThread,
		ClaimToken:            p.ClaimToken,
		MediaPendingSeconds:   p.MediaPendingSeconds,
		SenderGuestGeneration: p.GuestGeneration,
		ForceFresh:            p.Message.ForceFresh,
		SenderExternalID:      p.Message.Source.SenderID,
		SenderDisplayName:     p.Message.Source.SenderName,
	})
}

func (r *sessionBinder) BindMedia(ctx context.Context, p engine.BindMediaParams) (engine.BindMediaResult, error) {
	in := engine.BindMediaInput{
		MessageID:    p.MessageID,
		SessionID:    p.SessionID,
		WorkspaceID:  p.WorkspaceID,
		Sender:       p.Sender,
		MediaRefs:    p.MediaRefs,
		UploaderType: p.UploaderType,
	}
	if richer, ok := r.session.(interface {
		BindMediaRefsWithResult(context.Context, engine.BindMediaInput) (engine.BindMediaResult, error)
	}); ok {
		return richer.BindMediaRefsWithResult(ctx, in)
	}
	return engine.BindMediaResult{}, r.session.BindMediaRefs(ctx, in)
}

// ---- audit ----

type auditor struct{ q *db.Queries }

func (r *auditor) RecordDrop(ctx context.Context, instID pgtype.UUID, msg channel.InboundMessage, reason engine.DropReason) error {
	raw, _ := decodeZaloRaw(msg) // best-effort; a decode miss still audits
	return r.q.RecordChannelInboundDrop(ctx, db.RecordChannelInboundDropParams{
		ID:               dbid.NewV7(),
		ChannelType:      string(TypeZalo),
		EventType:        raw.EventType,
		DropReason:       string(reason),
		InstallationID:   instID,
		ChannelChatID:    nullText(msg.Source.ChatID),
		ChannelEventID:   nullText(msg.EventID),
		ChannelMessageID: nullText(msg.MessageID),
	})
}
