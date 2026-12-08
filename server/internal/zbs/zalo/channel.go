package zalo

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

type inboundInbox interface {
	Persist(context.Context, pgtype.UUID, pgtype.UUID, string, channel.InboundMessage) error
}

type guestPairService interface {
	AdmitPairAttempt(context.Context, pgtype.UUID, string) error
	RecordPairFailure(context.Context, pgtype.UUID) (string, error)
	Redeem(context.Context, pgtype.UUID, string, string, string) (db.ZaloGuestGrant, error)
}

type zaloChannel struct {
	botID, botName string
	generation     string
	api            *botAPI
	handler        channel.InboundHandler
	logger         *slog.Logger
	media          engine.MediaResolver
	inbox          inboundInbox
	installationID pgtype.UUID
	workspaceID    pgtype.UUID
	guest          guestPairService
	recent         *recentContextBuffer
	// noticed bounds replayed unsupported-media notices within this poll loop.
	noticed *recentSet
	// Only authorized bound users may receive unsupported-media notices.
	noticeAllowed func(context.Context, channel.InboundMessage) (bool, error)
	// dispatchRetryDelays overrides defaultDispatchRetryDelays in tests.
	dispatchRetryDelays []time.Duration
	// inboxRetryDelay overrides the durable-inbox hold delay in tests.
	inboxRetryDelay time.Duration
}

// getUpdates exposes no acknowledgement cursor, so a fetched update cannot be
// redelivered by the provider. Retry a failed dispatch in-process a bounded
// number of times; the engine's two-phase dedup claim on MessageID makes a
// retry of an already-landed message a duplicate drop, not a second turn.
var defaultDispatchRetryDelays = []time.Duration{500 * time.Millisecond, 2 * time.Second}

// dispatch hands msg to the engine, retrying transient failures. It returns
// false only when ctx is cancelled.
func (c *zaloChannel) dispatch(ctx context.Context, msg channel.InboundMessage) bool {
	delays := c.dispatchRetryDelays
	if delays == nil {
		delays = defaultDispatchRetryDelays
	}
	for attempt := 0; ; attempt++ {
		err := c.handler(ctx, msg)
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		if attempt >= len(delays) {
			c.logger.ErrorContext(ctx, "zalo: dispatch inbound failed; update dropped", "event_id", msg.EventID, "attempts", attempt+1, "error", err)
			return true
		}
		c.logger.WarnContext(ctx, "zalo: dispatch inbound failed; retrying", "event_id", msg.EventID, "attempt", attempt+1, "error", err)
		if !sleepContext(ctx, delays[attempt]) {
			return false
		}
	}
}

func (c *zaloChannel) Type() channel.Type               { return TypeZalo }
func (c *zaloChannel) Capabilities() channel.Capability { return channel.CapText }
func (c *zaloChannel) Disconnect(context.Context) error { return nil }
func (c *zaloChannel) Send(ctx context.Context, out channel.OutboundMessage) (channel.SendResult, error) {
	ids, err := c.api.SendMessage(ctx, out.ChatID, out.Text)
	result := channel.SendResult{MessageIDs: ids}
	if len(ids) > 0 {
		result.MessageID = ids[0]
	}
	return result, err
}
func (c *zaloChannel) Connect(ctx context.Context) error {
	if c.handler == nil {
		return errors.New("zalo: inbound handler not configured")
	}
	for {
		updates, err := c.api.GetUpdates(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			c.logger.WarnContext(ctx, "zalo: polling failed", "error", err)
			if !sleepContext(ctx, 2*time.Second) {
				return nil
			}
			return err
		}
		for _, u := range updates {
			if ctx.Err() != nil {
				return nil
			}
			// Consume pairing attempts before normalization, recent group context,
			// durable inbox and logs. A group command or malformed secret is never
			// treated as conversation content.
			if code, pair := zaloGuestPairCommand(u.Message.Text, u.Message.Caption, c.botName); pair {
				if u.EventName == "message.text.received" &&
					strings.EqualFold(strings.TrimSpace(u.Message.Chat.ChatType), "PRIVATE") &&
					u.Message.From.ID != "" && !u.Message.From.IsBot && string(u.Message.From.ID) != c.botID {
					answer := c.redeemGuestPair(ctx, string(u.Message.From.ID), code, u.Message.From.DisplayName)
					// Best effort: the attempt is consumed whether or not the reply lands.
					if _, err := c.api.SendMessage(ctx, string(u.Message.Chat.ID), answer); err != nil {
						c.logger.WarnContext(ctx, "zalo: pairing reply failed", "error", err)
					}
				}
				continue
			}
			msg, ok := inboundFromUpdateGen(u, c.botID, c.botName, c.generation)
			if !ok {
				continue
			}
			if msg.Source.ChatType == channel.ChatTypeGroup {
				if msg.AddressedToBot {
					msg = enrichWithRecentContext(msg, string(u.Message.MessageID), c.recent)
				} else {
					if entry, ok := recentEntryFromUpdate(u); ok {
						c.recent.Record(msg.Source.ChatID, entry)
					}
					continue
				}
			}
			if msg.Type == channel.MsgTypeImage && c.media != nil && c.media.HasMedia(msg) {
				if !c.persistOrDispatch(ctx, msg) {
					return nil
				}
				c.recordGroupContext(msg, u)
				continue
			}
			if msg.Type != channel.MsgTypeText {
				if c.noticeAllowed == nil {
					continue
				}
				allowed, err := c.noticeAllowed(ctx, msg)
				if err != nil {
					c.logger.WarnContext(ctx, "zalo: unsupported notice authorization failed", "event_id", msg.EventID, "error", err)
				}
				if err != nil || !allowed || !c.noticed.add(msg.EventID) {
					continue
				}
				if _, err := c.api.SendMessage(ctx, msg.Source.ChatID, "Sorry, I can't handle images yet. Please send text."); err != nil {
					c.noticed.remove(msg.EventID)
					c.logger.WarnContext(ctx, "zalo: unsupported notice failed", "error", err)
				}
				continue
			}
			if msg.Text == "" {
				continue
			}
			if !c.persistOrDispatch(ctx, msg) {
				return nil
			}
			c.recordGroupContext(msg, u)
		}
		if len(updates) == 0 && !sleepContext(ctx, 500*time.Millisecond) {
			return nil
		}
	}
}

const (
	guestPairInvalidText = "This invitation is invalid or expired. Ask the agent owner for a new code."
	guestPairedText      = "You're paired. You can now message this agent here or mention it in a group. Group chat context is shared."
	guestPairUnavailable = "Pairing is temporarily unavailable. Please try again in a few minutes."
)

// redeemGuestPair admits and redeems one private attempt and picks the reply.
// Malformed attempts still consume the throttle budget, but an empty code
// never reaches redemption. Only a definite product outcome says "invalid";
// a throttle or an infrastructure failure says "try later", and since the
// redemption transaction rolled back the invitation is still unconsumed.
// Logs never carry the code.
func (c *zaloChannel) redeemGuestPair(ctx context.Context, senderID, code, displayName string) string {
	if c.guest == nil {
		return guestPairInvalidText
	}
	if err := c.guest.AdmitPairAttempt(ctx, c.installationID, senderID); err != nil {
		if !errors.Is(err, ErrGuestThrottled) {
			c.logger.WarnContext(ctx, "zalo: pairing admission failed", "error", err)
		}
		return guestPairUnavailable
	}
	if code == "" {
		c.recordPairFailure(ctx)
		return guestPairInvalidText
	}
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
		c.logger.WarnContext(ctx, "zalo: pairing redemption failed", "error", err)
		return guestPairUnavailable
	}
}

// recordPairFailure feeds the operator warning for unusual pairing failure
// volume. Best effort: it never changes the reply.
func (c *zaloChannel) recordPairFailure(ctx context.Context) {
	scope, err := c.guest.RecordPairFailure(ctx, c.installationID)
	if err != nil {
		c.logger.WarnContext(ctx, "zalo: recording pairing failure failed", "error", err)
		return
	}
	if scope != "" {
		c.logger.WarnContext(ctx, "zalo: pairing failures exceeded threshold", "scope", scope)
	}
}

// persistOrDispatch does not move past a fetched update until its durable row
// commits. Zalo exposes no ACK/cursor, so failing closed here cannot recover a
// crash before commit, but it prevents a transient DB outage from dropping
// updates already held in this poller's memory. It returns false only when ctx
// is cancelled.
func (c *zaloChannel) persistOrDispatch(ctx context.Context, msg channel.InboundMessage) bool {
	if c.inbox == nil {
		return c.dispatch(ctx, msg)
	}
	delay := c.inboxRetryDelay
	if delay == 0 {
		delay = 2 * time.Second
	}
	for ctx.Err() == nil {
		err := c.inbox.Persist(ctx, c.installationID, c.workspaceID, c.generation, msg)
		if err == nil || errors.Is(err, ErrInboxStale) {
			return true
		}
		if errors.Is(err, ErrInboxInvalid) {
			c.logger.WarnContext(ctx, "zalo: invalid inbound update refused", "event_id", msg.EventID)
			return true
		}
		c.logger.WarnContext(ctx, "zalo: inbound inbox unavailable; holding fetched update", "event_id", msg.EventID, "error", err)
		if !sleepContext(ctx, delay) {
			break
		}
	}
	return false
}

// recordGroupContext remembers a group line after it is handed off, so a later
// mention sees it without the current turn repeating itself.
func (c *zaloChannel) recordGroupContext(msg channel.InboundMessage, u Update) {
	if msg.Source.ChatType != channel.ChatTypeGroup {
		return
	}
	if entry, ok := recentEntryFromUpdate(u); ok {
		c.recent.Record(msg.Source.ChatID, entry)
	}
}

// zaloGuestPairCommand checks the message text and an image caption. Either
// can carry a pasted code; both are consumed before normalization. Group
// messages need an @mention, so a verified mention prefix is stripped first.
// Beyond the exact command, the line is scanned like Telegram does: "/pair"
// anywhere is a malformed attempt, and "/start <x>" is one when the command
// leads the line (only @mentions before it) or <x> looks like a code. Prose
// such as "type /start now" is not swallowed; bare "/start" and "/start pair"
// (member linking) are never attempts.
func zaloGuestPairCommand(text, caption, botName string) (string, bool) {
	for _, candidate := range []string{text, caption} {
		stripped, _ := stripVerifiedMention(candidate, botName)
		for _, line := range []string{candidate, stripped} {
			if code, pair := GuestPairCommand(line); pair {
				return code, true
			}
		}
		for _, line := range []string{candidate, stripped} {
			if loosePairAttempt(line) {
				return "", true
			}
		}
	}
	return "", false
}

// loosePairAttempt reports a pairing command anywhere in line.
func loosePairAttempt(line string) bool {
	fields := strings.Fields(line)
	leading := true
	for i, field := range fields {
		atLeading := leading
		if !strings.HasPrefix(field, "@") {
			leading = false
		}
		switch pairCommandName(field) {
		case "/pair":
			return true
		case "/start":
			if i+1 >= len(fields) {
				continue
			}
			arg := pairArgument(fields[i+1])
			if !strings.EqualFold(arg, "pair") {
				if atLeading || codeLike(arg) {
					return true
				}
			} else if i+2 < len(fields) && (atLeading || codeLike(pairArgument(fields[i+2]))) {
				// "/start pair <x>" is not the member-linking payload; fail
				// closed in case <x> is a code.
				return true
			}
		}
	}
	return false
}

// pairCommandName normalizes "/Pair@SomeBot," to "/pair": surrounding
// punctuation and a bot suffix cannot hide a command.
func pairCommandName(word string) string {
	word = strings.TrimFunc(word, func(r rune) bool {
		return r != '/' && !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	word, _, _ = strings.Cut(word, "@")
	return strings.ToLower(word)
}

func pairArgument(word string) string {
	return strings.TrimFunc(word, func(r rune) bool {
		return r != '_' && r != '-' && !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
}

// codeLike is a loose invitation-code shape that also covers truncated or
// mistyped codes: a long run of the code alphabet.
func codeLike(s string) bool {
	if len(s) < 16 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if !isGuestCodeByte(s[i]) {
			return false
		}
	}
	return true
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

type ChannelDeps struct {
	Decrypt           Decrypter
	Logger            *slog.Logger
	APIBase           string
	HTTPClient        *http.Client
	Queries           *db.Queries
	Media             engine.MediaResolver
	Inbox             *Inbox
	RecentContextSize int
	Guest             *GuestService
}

func RegisterZalo(reg *channel.Registry, deps ChannelDeps) {
	reg.Register(TypeZalo, newZaloFactory(deps))
}
func newZaloFactory(deps ChannelDeps) channel.Factory {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return func(cfg channel.Config) (channel.Channel, error) {
		creds, err := decodeCredentials(cfg.Raw, deps.Decrypt)
		if err != nil {
			return nil, err
		}
		if creds.BotID == "" || creds.BotToken == "" {
			return nil, errors.New("zalo: incomplete installation")
		}
		if err := validateBotToken(creds.BotToken); err != nil {
			return nil, err
		}
		name := creds.BotName
		if name == "" {
			name = creds.AccountName
		}
		var guest guestPairService
		identity := &identityResolver{q: deps.Queries}
		if deps.Guest != nil {
			guest = deps.Guest
			identity.guest = deps.Guest
		}
		var noticeAllowed func(context.Context, channel.InboundMessage) (bool, error)
		if deps.Queries != nil {
			noticeAllowed = func(ctx context.Context, msg channel.InboundMessage) (bool, error) {
				inst, err := (&installationResolver{q: deps.Queries}).ResolveInstallation(ctx, msg)
				if err != nil || !inst.Active {
					return false, err
				}
				_, err = identity.ResolveSender(ctx, inst, msg)
				return err == nil, err
			}
		}
		var workspaceID pgtype.UUID
		// Assign only a non-nil *Inbox: a typed nil inside the interface would
		// disable the inline-dispatch fallback in persistOrDispatch.
		var inbox inboundInbox
		if deps.Inbox != nil {
			inbox = deps.Inbox
			if deps.Queries == nil || !cfg.ID.Valid {
				return nil, errors.New("zalo: durable inbox requires installation identity")
			}
			lookupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			inst, err := deps.Queries.GetChannelInstallation(lookupCtx, db.GetChannelInstallationParams{ID: cfg.ID, ChannelType: string(TypeZalo)})
			if err != nil {
				return nil, errors.New("zalo: installation scope unavailable")
			}
			workspaceID = inst.WorkspaceID
		}
		return &zaloChannel{botID: creds.BotID, botName: name, generation: installGeneration(cfg.Raw), api: newBotAPI(deps.APIBase, creds.BotToken, deps.HTTPClient), handler: cfg.Handler, logger: logger, noticed: newRecentSet(512), noticeAllowed: noticeAllowed, media: deps.Media, inbox: inbox, installationID: cfg.ID, workspaceID: workspaceID, guest: guest, recent: newRecentContextBuffer(deps.RecentContextSize)}, nil
	}
}

// Ensure compile-time conformance before a factory is registered.
var _ channel.Channel = (*zaloChannel)(nil)

// recentSet remembers the most recent keys in insertion order.
type recentSet struct {
	limit int
	order []string
	seen  map[string]struct{}
}

func newRecentSet(limit int) *recentSet {
	return &recentSet{limit: limit, seen: make(map[string]struct{}, limit)}
}

// add reports whether key was new. A nil set treats every key as new.
func (s *recentSet) add(key string) bool {
	if s == nil || key == "" {
		return true
	}
	if _, ok := s.seen[key]; ok {
		return false
	}
	s.seen[key] = struct{}{}
	s.order = append(s.order, key)
	if len(s.order) > s.limit {
		delete(s.seen, s.order[0])
		s.order = s.order[1:]
	}
	return true
}

func (s *recentSet) remove(key string) {
	if s == nil {
		return
	}
	delete(s.seen, key)
}
