package telegram

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	"github.com/multica-ai/multica/server/internal/zbs/senderpolicy"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// Guest gates for the Telegram adapter. Each gate is called from the upstream
// file that owns the step it fences.

type identityQueries interface {
	GetChannelUserBindingByUserID(context.Context, db.GetChannelUserBindingByUserIDParams) (db.ChannelUserBinding, error)
	GetMemberByUserAndWorkspace(context.Context, db.GetMemberByUserAndWorkspaceParams) (db.Member, error)
	GetAgentInWorkspace(context.Context, db.GetAgentInWorkspaceParams) (db.Agent, error)
	ListAgentInvocationTargets(context.Context, pgtype.UUID) ([]db.AgentInvocationTarget, error)
}

type guestLookup interface {
	ResolveGuest(context.Context, pgtype.UUID, string) (db.TelegramGuestGrant, error)
}

// resolveGuestSender maps an unbound sender to an active channel guest grant.
// No grant is unbound; a grant that no longer admits the sender, or that does
// not match this installation, workspace and agent, is not allowed.
func (r *identityResolver) resolveGuestSender(ctx context.Context, inst engine.ResolvedInstallation, msg channel.InboundMessage) (engine.ResolvedIdentity, error) {
	if r.guest == nil {
		return engine.ResolvedIdentity{}, engine.ErrSenderUnbound
	}
	grant, err := r.guest.ResolveGuest(ctx, inst.ID, msg.Source.SenderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return engine.ResolvedIdentity{}, engine.ErrSenderUnbound
	}
	if errors.Is(err, ErrGuestInviteInvalid) {
		return engine.ResolvedIdentity{}, engine.ErrSenderNotAllowed
	}
	if err != nil {
		return engine.ResolvedIdentity{}, err
	}
	if !inst.Active || grant.WorkspaceID != inst.WorkspaceID || grant.AgentID != inst.AgentID || !grant.ShadowUserID.Valid || grant.GrantGeneration <= 0 {
		return engine.ResolvedIdentity{}, engine.ErrSenderNotAllowed
	}
	return engine.ResolvedIdentity{UserID: grant.ShadowUserID, Kind: engine.SenderGuest, GrantGeneration: grant.GrantGeneration}, nil
}

// invokingMember applies the agent invocation policy to a bound member.
func (r *identityResolver) invokingMember(ctx context.Context, inst engine.ResolvedInstallation, userID pgtype.UUID) (engine.ResolvedIdentity, error) {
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
	if !senderpolicy.MemberMayInvoke(agent, targets, userID, inst.WorkspaceID) {
		return engine.ResolvedIdentity{}, engine.ErrSenderNotAllowed
	}
	return engine.ResolvedIdentity{UserID: userID, Kind: engine.SenderMember}, nil
}

// guestPairService is the redemption surface the polling loop needs.
// *GuestService implements it; tests substitute a fake.
type guestPairService interface {
	AdmitPairAttempt(context.Context, pgtype.UUID, string) error
	RecordPairFailure(context.Context, pgtype.UUID) (string, error)
	Redeem(context.Context, pgtype.UUID, string, string, string) (db.TelegramGuestGrant, error)
}

const (
	guestPairInvalidText = "This invitation is invalid or expired. Ask the agent owner for a new link."
	guestPairedText      = "You're paired. You can now message this agent here or mention it in a group. Group chat context is shared."
	guestPairUnavailable = "Pairing is temporarily unavailable. Please try again in a few minutes."
)

// interceptGuestPair consumes any message whose text or caption carries a
// pairing command anywhere in the line — "/pair <code>", "@bot /pair <code>",
// "please /start <code>", a pasted invitation deep link, valid or malformed.
// A consumed message never reaches recent context, audit, dedup or the agent,
// in groups and before guest rollout alike. Only a private chat from a human
// sender gets an answer, and only a well-formed command there can redeem; a
// group attempt is swallowed silently so the bot never acknowledges a code in
// front of other members. Bare "/start" and "/start pair" (member linking)
// are not attempts and fall through untouched.
//
// The update always counts as consumed once intercepted. A reply Telegram
// refuses (the user blocked the bot, 403, 429) is logged and dropped: failing
// the update would end the polling loop, redeliver the same update and fail
// again, starving the installation. A database failure while admitting or
// redeeming fails closed the same way: the redemption transaction rolls back,
// so the invitation stays unconsumed, the sender is told to retry later, and
// the update is not redelivered. Logs never carry the code or message text.
func (c *telegramChannel) interceptGuestPair(ctx context.Context, m *Message) bool {
	if !isGuestPairAttempt(m.Text, m.Caption) {
		return false
	}
	if m.Chat.Type != "private" || m.From == nil || m.From.IsBot || m.From.ID == c.botID {
		return true
	}
	text := m.Text
	if text == "" {
		text = m.Caption
	}
	// An exact command, optionally addressed with the bot's own mention, is
	// the only shape that redeems. Anything else is answered as invalid but
	// still counts against the attempt budget.
	code, _ := guestPairCommand(normalizeText(text, c.botUsername), c.botUsername)
	answer := c.redeemGuestPair(ctx, m, code)
	if _, err := c.api.SendMessage(ctx, sendMessageParams{ChatID: m.Chat.ID, Text: answer}); err != nil {
		c.logger.WarnContext(ctx, "telegram: pairing reply failed; update consumed", "bot_id", c.botID, "error", err)
	}
	return true
}

// redeemGuestPair admits and redeems one private attempt and picks the reply.
// Only a definite product outcome says "invalid"; an infrastructure failure
// says "try later" so the sender does not discard a still-valid invitation.
func (c *telegramChannel) redeemGuestPair(ctx context.Context, m *Message, code string) string {
	if c.guest == nil {
		return guestPairInvalidText
	}
	senderID := strconv.FormatInt(m.From.ID, 10)
	if err := c.guest.AdmitPairAttempt(ctx, c.installationID, senderID); err != nil {
		if !errors.Is(err, ErrGuestThrottled) {
			c.logger.WarnContext(ctx, "telegram: pairing admission failed", "bot_id", c.botID, "error", err)
		}
		return guestPairUnavailable
	}
	if code == "" {
		c.recordPairFailure(ctx)
		return guestPairInvalidText
	}
	displayName := strings.TrimSpace(m.From.FirstName + " " + m.From.LastName)
	_, err := c.guest.Redeem(ctx, c.installationID, senderID, code, displayName)
	switch {
	case err == nil:
		return guestPairedText
	case errors.Is(err, ErrGuestInviteInvalid), errors.Is(err, ErrGuestAlreadyPaired), errors.Is(err, ErrGuestOwnerRequired):
		c.recordPairFailure(ctx)
		return guestPairInvalidText
	case errors.Is(err, ErrGuestAgentNotShared):
		// A valid invite for an agent the owner has since narrowed. Not a
		// guessing failure, and the invite stays unconsumed.
		return guestPairInvalidText
	default:
		c.logger.WarnContext(ctx, "telegram: pairing redemption failed", "bot_id", c.botID, "error", err)
		return guestPairUnavailable
	}
}

// recordPairFailure feeds the operator warning for unusual pairing failure
// volume. Best effort: it never changes the reply.
func (c *telegramChannel) recordPairFailure(ctx context.Context) {
	scope, err := c.guest.RecordPairFailure(ctx, c.installationID)
	if err != nil {
		c.logger.WarnContext(ctx, "telegram: recording pairing failure failed", "bot_id", c.botID, "error", err)
		return
	}
	if scope != "" {
		c.logger.WarnContext(ctx, "telegram: pairing failures exceeded threshold", "bot_id", c.botID, "scope", scope)
	}
}

type guestActivity interface {
	Active(context.Context, pgtype.UUID, pgtype.UUID, int64) (bool, error)
}

var errGuestMediaInactive = errors.New("guest grant inactive")

// guestActive fails closed for guests and never consults grants for members.
func (r *mediaResolver) guestActive(ctx context.Context, inst engine.ResolvedInstallation, identity engine.ResolvedIdentity) bool {
	if identity.Kind != engine.SenderGuest {
		return true
	}
	if r.guest == nil || identity.GrantGeneration <= 0 {
		return false
	}
	active, err := r.guest.Active(ctx, inst.ID, identity.UserID, identity.GrantGeneration)
	return err == nil && active
}

// guestMayBeNotified keeps a revoked guest from receiving the media
// unavailable notice. Members are always notified.
func (r *mediaResolver) guestMayBeNotified(ctx context.Context, inst engine.ResolvedInstallation, identity engine.ResolvedIdentity) bool {
	if identity.Kind != engine.SenderGuest {
		return true
	}
	if r.guest == nil {
		return false
	}
	active, err := r.guest.Active(ctx, inst.ID, identity.UserID, identity.GrantGeneration)
	return err == nil && active
}

// deferUnknownGuestGrant lets the terminal reply take its turn when the guest
// grant lookup failed at resolve: nothing is sent before guestTerminalGate
// re-checks the grant, and that gate retries a lookup error on a budget and
// settles the turn instead of dropping it. Any other error is returned as is.
func (o *Outbound) deferUnknownGuestGrant(ctx context.Context, target *replyTarget, err error) error {
	if errors.Is(err, errGuestGrantUnknown) && target != nil {
		o.logger.WarnContext(ctx, "telegram outbound: guest grant check failed at resolve; deferring to delivery", "error", err)
		return nil
	}
	return err
}

// guestDeliveryFence checks the guest fence snapshotted on a task delivery.
// deliverable=false drops the delivery: a half-populated fence is corrupt
// metadata, never a member delivery, and an inactive grant cannot be served.
// A lookup error is unknown, not inactive: the delivery stays deliverable and
// the error is returned wrapped in errGuestGrantUnknown, so the terminal path
// can defer the decision to guestTerminalGate, which runs before every send;
// every other caller treats it as an error.
func (o *Outbound) guestDeliveryFence(ctx context.Context, delivery db.ChannelTaskDelivery) (bool, error) {
	if delivery.GuestShadowUserID.Valid != delivery.GuestGrantGeneration.Valid ||
		(delivery.GuestShadowUserID.Valid && delivery.GuestGrantGeneration.Int64 <= 0) {
		return false, nil
	}
	if !delivery.GuestShadowUserID.Valid {
		return true, nil
	}
	active, err := o.checkGuestGrant(ctx, delivery.InstallationID, delivery.GuestShadowUserID, delivery.GuestGrantGeneration.Int64)
	if err != nil {
		return true, fmt.Errorf("%w: %w", errGuestGrantUnknown, err)
	}
	return active, nil
}

// errGuestGrantUnknown marks a guest-grant lookup that failed with an error.
// resolveTarget returns it alongside a usable target.
var errGuestGrantUnknown = errors.New("telegram guest grant lookup failed")

// checkGuestGrant intentionally fails closed when a test/alternate query source
// cannot check grants. Production *db.Queries implements the method.
func (o *Outbound) checkGuestGrant(ctx context.Context, installationID, shadowID pgtype.UUID, generation int64) (bool, error) {
	checker, ok := o.q.(interface {
		CheckTelegramGuestGrant(context.Context, db.CheckTelegramGuestGrantParams) (bool, error)
	})
	if !ok {
		return false, errors.New("guest grant checker unavailable")
	}
	return checker.CheckTelegramGuestGrant(ctx, db.CheckTelegramGuestGrantParams{
		InstallationID: installationID, ShadowUserID: shadowID, GrantGeneration: generation,
	})
}

// guestDeliveryActive is checked immediately before each Telegram text call.
// A grant from an earlier pairing generation cannot deliver after re-pairing.
// It folds a lookup error into false, so it only suits stream edits, which a
// later frame or the final answer supersedes. The terminal reply and failure
// notice use guestTerminalGate, attachments guestAttachmentActive.
func (o *Outbound) guestDeliveryActive(ctx context.Context, target *replyTarget) bool {
	active, err := o.guestDeliveryCheck(ctx, target)
	if err != nil {
		o.logger.WarnContext(ctx, "telegram outbound: guest grant check failed", "error", err)
	}
	return err == nil && active
}

// guestDeliveryCheck reports whether target may receive a send. A non-nil
// error means the grant could not be read, which proves nothing either way.
func (o *Outbound) guestDeliveryCheck(ctx context.Context, target *replyTarget) (bool, error) {
	if target == nil {
		return false, nil
	}
	if !target.guestShadowUserID.Valid {
		return true, nil
	}
	return o.checkGuestGrant(ctx, target.installationID, target.guestShadowUserID, target.guestGrantGeneration)
}

const (
	// maxGuestCheckErrorAttempts bounds how many consecutive failed grant
	// lookups one terminal reply waits through before giving the turn back.
	maxGuestCheckErrorAttempts = 6
	guestCheckRetryBase        = time.Second
)

// guestTerminalGate fences the terminal reply and the failure notice. A
// definite inactive grant settles the turn as guest_grant_inactive. A lookup
// error keeps the lease and retries with a growing delay. Terminal replies
// have no durable re-enqueue (the queue is fed only by bus events), so once
// the budget is spent the turn is settled as guest_check_unavailable rather
// than released into a state nothing would ever pick up again; the streamed
// placeholder, if any, is left as it is, like every other give-up settle.
// ok=false means the caller must return result.
func (o *Outbound) guestTerminalGate(ctx context.Context, reply *terminalReply) (terminalRequestResult, bool) {
	active, err := o.guestDeliveryCheck(ctx, reply.target)
	if err != nil {
		reply.guestCheckAttempts++
		if reply.guestCheckAttempts < maxGuestCheckErrorAttempts {
			o.logger.WarnContext(ctx, "telegram outbound: guest grant check failed; retrying",
				"turn_id", uuidText(reply.turn.id), "attempt", reply.guestCheckAttempts, "error", err)
			return terminalRequestResult{retryAt: o.now().Add(time.Duration(reply.guestCheckAttempts) * guestCheckRetryBase)}, false
		}
		o.logger.ErrorContext(ctx, "telegram outbound: guest grant stayed unreadable; reply not delivered",
			"turn_id", uuidText(reply.turn.id), "attempts", reply.guestCheckAttempts, "error", err)
		o.settleDelivery(ctx, reply.lease, "guest_check_unavailable")
		return terminalRequestResult{done: true, err: fmt.Errorf("check guest grant before delivery: %w", err)}, false
	}
	reply.guestCheckAttempts = 0
	if !active {
		o.settleDelivery(ctx, reply.lease, "guest_grant_inactive")
		return terminalRequestResult{done: true}, false
	}
	return terminalRequestResult{}, true
}

var errGuestAttachmentInactive = errors.New("telegram guest grant inactive")

// guestAttachmentActive fences each attachment call. The text reply is
// already in the chat, so a lookup error is retried on the same short budget
// as the attachment lookup instead of silently dropping the files; only a
// definite inactive grant, or a lookup that keeps failing (logged at Error),
// stops them.
func (o *Outbound) guestAttachmentActive(ctx context.Context, target *replyTarget) bool {
	var err error
	for attempt := 0; attempt < attachmentLookupAttempts; attempt++ {
		if attempt > 0 && o.wait(ctx, attachmentLookupRetryDelay) != nil {
			break
		}
		var active bool
		active, err = o.guestDeliveryCheck(ctx, target)
		if err == nil {
			return active
		}
	}
	o.logger.ErrorContext(ctx, "telegram outbound: guest grant stayed unreadable; attachments not delivered", "error", err)
	return false
}

const (
	msgAccessDenied = "You do not have permission to use this agent. Ask the agent owner for access."
	msgNotMember    = "You're not a member of this Multica workspace. Ask a workspace admin to invite you."
	msgGroupUnbound = "Link your Telegram account in a private chat with this bot, then return here. The agent owner can view Telegram conversations in Multica."
)

// groupUnboundText asks an unbound group sender to link in a private chat and
// adds the bot's pairing deep link when its username is known.
func groupUnboundText(inst engine.ResolvedInstallation) string {
	text := msgGroupUnbound
	if row, ok := inst.Platform.(db.ChannelInstallation); ok {
		username := strings.TrimPrefix(DecodePublicConfig(row.Config).BotUsername, "@")
		if username != "" {
			text += "\nhttps://t.me/" + url.PathEscape(username) + "?start=pair"
		}
	}
	return text
}

// refusalReplyText answers a sender the invocation policy or membership check
// refused, in a private chat or when the bot was addressed in a group.
func refusalReplyText(res engine.Result, msg channel.InboundMessage) string {
	if msg.Source.ChatType != channel.ChatTypeP2P && (msg.Source.ChatType != channel.ChatTypeGroup || !msg.AddressedToBot) {
		return ""
	}
	switch res.DropReason {
	case engine.DropReasonInvocationDenied:
		return msgAccessDenied
	case engine.DropReasonNonWorkspaceMember:
		return msgNotMember
	default:
		return ""
	}
}

// authorizeBindingInvoker refuses a binding the agent's invocation policy
// would not let the member use, or one for an installation that is no longer
// active: a token minted before revoke must not bind to the revoked
// installation. Returning before commit rolls the token consume back.
func authorizeBindingInvoker(ctx context.Context, qtx *db.Queries, row db.ChannelBindingToken, multicaUserID pgtype.UUID) error {
	installation, err := qtx.GetChannelInstallationInWorkspace(ctx, db.GetChannelInstallationInWorkspaceParams{
		ID: row.InstallationID, WorkspaceID: row.WorkspaceID, ChannelType: string(TypeTelegram),
	})
	if err != nil {
		return fmt.Errorf("load telegram installation: %w", err)
	}
	if installation.Status != "active" {
		return ErrBindingTokenInvalid
	}
	agent, err := qtx.GetAgentInWorkspace(ctx, db.GetAgentInWorkspaceParams{
		ID: installation.AgentID, WorkspaceID: row.WorkspaceID,
	})
	if err != nil {
		return fmt.Errorf("load telegram agent: %w", err)
	}
	targets, err := qtx.ListAgentInvocationTargets(ctx, agent.ID)
	if err != nil && agent.PermissionMode == "public_to" {
		return fmt.Errorf("load agent invocation targets: %w", err)
	}
	if !senderpolicy.MemberMayInvoke(agent, targets, multicaUserID, row.WorkspaceID) {
		return ErrBindingNotAllowed
	}
	return nil
}
