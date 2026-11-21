package telegram

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	"github.com/multica-ai/multica/server/internal/service"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

const GuestInviteTTL = 24 * time.Hour

var (
	ErrGuestInviteInvalid = errors.New("telegram: invitation invalid or expired")
	ErrGuestOwnerRequired = errors.New("telegram: agent owner required")
	// ErrGuestAgentNotShared: guests follow the agent invocation policy as
	// ordinary members, so only an agent shared with the whole workspace can
	// have guests. Issuing an invite for any other agent is refused.
	ErrGuestAgentNotShared = errors.New("telegram: agent is not shared with the whole workspace")
	ErrGuestAlreadyPaired  = errors.New("telegram: sender already paired")
	ErrGuestThrottled      = errors.New("telegram: pairing temporarily unavailable")
)

type GuestInviteWithCode struct {
	Invite db.TelegramGuestInvite
	Code   string
}

// GuestService owns invitation creation and atomic redemption. It never logs
// invitation codes, and only Issue returns one to the caller.
type GuestService struct {
	q        *db.Queries
	tx       engine.TxStarter
	now      func() time.Time
	attempts guestAttemptStore
	// lastPrune is the unix-nano time this process last pruned closed
	// rate-limit windows; pruning runs at most once per guestAttemptPruneEvery.
	lastPrune atomic.Int64
}

// guestAttemptStore is the rate-limit state AdmitPairAttempt reads and
// prunes. Production *db.Queries implements it; tests substitute a fake.
type guestAttemptStore interface {
	CountTelegramGuestAttempt(context.Context, db.CountTelegramGuestAttemptParams) (int32, error)
	DeleteExpiredTelegramGuestAttempts(context.Context, pgtype.Timestamptz) (int64, error)
}

func NewGuestService(q *db.Queries, tx engine.TxStarter) *GuestService {
	s := &GuestService{q: q, tx: tx, now: time.Now}
	if q != nil {
		s.attempts = q
	}
	return s
}

func guestUUID() (pgtype.UUID, error) { return util.ParseUUID(uuid.NewString()) }

func (s *GuestService) Issue(ctx context.Context, installationID, ownerID pgtype.UUID, alias string) (GuestInviteWithCode, error) {
	alias = strings.TrimSpace(alias)
	if len([]rune(alias)) < 1 || len([]rune(alias)) > 80 {
		return GuestInviteWithCode{}, ErrGuestInviteInvalid
	}
	tx, err := s.tx.Begin(ctx)
	if err != nil {
		return GuestInviteWithCode{}, fmt.Errorf("begin guest invitation: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.q.WithTx(tx)
	inst, err := lockGuestInstallation(ctx, tx, installationID)
	if err != nil {
		return GuestInviteWithCode{}, err
	}
	agent, err := q.GetAgentInWorkspace(ctx, db.GetAgentInWorkspaceParams{ID: inst.AgentID, WorkspaceID: inst.WorkspaceID})
	if err != nil {
		return GuestInviteWithCode{}, fmt.Errorf("load guest agent: %w", err)
	}
	if agent.OwnerID != ownerID || agent.ArchivedAt.Valid {
		return GuestInviteWithCode{}, ErrGuestOwnerRequired
	}
	if _, err = q.GetMemberByUserAndWorkspace(ctx, db.GetMemberByUserAndWorkspaceParams{UserID: ownerID, WorkspaceID: inst.WorkspaceID}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return GuestInviteWithCode{}, ErrGuestOwnerRequired
		}
		return GuestInviteWithCode{}, fmt.Errorf("check guest owner membership: %w", err)
	}
	shared, err := service.GuestMayInvokeAgent(ctx, q, agent)
	if err != nil {
		return GuestInviteWithCode{}, fmt.Errorf("check guest invocation policy: %w", err)
	}
	if !shared {
		return GuestInviteWithCode{}, ErrGuestAgentNotShared
	}
	code, err := randomBindingToken(32)
	if err != nil {
		return GuestInviteWithCode{}, fmt.Errorf("generate guest invitation: %w", err)
	}
	id, err := guestUUID()
	if err != nil {
		return GuestInviteWithCode{}, err
	}
	invite, err := q.CreateTelegramGuestInvite(ctx, db.CreateTelegramGuestInviteParams{
		ID: id, InstallationID: inst.ID, WorkspaceID: inst.WorkspaceID, AgentID: inst.AgentID,
		IssuedByUserID: ownerID, Alias: alias, CodeHash: hashBindingToken(code),
		ExpiresAt: pgtype.Timestamptz{Time: s.now().Add(GuestInviteTTL), Valid: true},
	})
	if err != nil {
		return GuestInviteWithCode{}, fmt.Errorf("create guest invitation: %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return GuestInviteWithCode{}, fmt.Errorf("commit guest invitation: %w", err)
	}
	return GuestInviteWithCode{Invite: invite, Code: code}, nil
}

// Redeem accepts only high-entropy codes. The adapter must enforce private
// chat and throttle attempts before calling this method.
func (s *GuestService) Redeem(ctx context.Context, installationID pgtype.UUID, telegramUserID, code, displayName string) (db.TelegramGuestGrant, error) {
	if !validGuestCode(code) || strings.TrimSpace(telegramUserID) == "" {
		return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
	}
	tx, err := s.tx.Begin(ctx)
	if err != nil {
		return db.TelegramGuestGrant{}, fmt.Errorf("begin guest redemption: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.q.WithTx(tx)
	inst, err := lockGuestInstallation(ctx, tx, installationID)
	if err != nil {
		return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
	}
	invite, err := q.LockTelegramGuestInviteByCode(ctx, db.LockTelegramGuestInviteByCodeParams{InstallationID: installationID, CodeHash: hashBindingToken(code)})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
		}
		return db.TelegramGuestGrant{}, fmt.Errorf("lock guest invitation: %w", err)
	}
	if invite.ConsumedAt.Valid || invite.RevokedAt.Valid || !invite.ExpiresAt.Valid || !invite.ExpiresAt.Time.After(s.now()) || invite.WorkspaceID != inst.WorkspaceID || invite.AgentID != inst.AgentID {
		return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
	}
	var currentOwner pgtype.UUID
	var archivedAt pgtype.Timestamptz
	var permissionMode string
	err = tx.QueryRow(ctx, `SELECT owner_id, archived_at, permission_mode FROM agent WHERE id = $1 AND workspace_id = $2 FOR SHARE`, inst.AgentID, inst.WorkspaceID).
		Scan(&currentOwner, &archivedAt, &permissionMode)
	if err != nil || archivedAt.Valid || currentOwner != invite.IssuedByUserID {
		return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
	}
	// The owner may have narrowed the agent since issuing the invite. Pairing
	// a guest the engine would then ignore helps no one; refuse and roll back
	// so the invite stays usable once the agent is shared again.
	shared, err := service.GuestMayInvokeAgent(ctx, q, db.Agent{ID: inst.AgentID, WorkspaceID: inst.WorkspaceID, PermissionMode: permissionMode})
	if err != nil {
		return db.TelegramGuestGrant{}, fmt.Errorf("check guest invocation policy: %w", err)
	}
	if !shared {
		return db.TelegramGuestGrant{}, ErrGuestAgentNotShared
	}
	if _, err = q.GetMemberByUserAndWorkspace(ctx, db.GetMemberByUserAndWorkspaceParams{UserID: invite.IssuedByUserID, WorkspaceID: inst.WorkspaceID}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
		}
		return db.TelegramGuestGrant{}, fmt.Errorf("check guest invitation issuer membership: %w", err)
	}
	_, err = q.GetChannelUserBindingByUserID(ctx, db.GetChannelUserBindingByUserIDParams{InstallationID: installationID, ChannelUserID: telegramUserID})
	if err == nil {
		return db.TelegramGuestGrant{}, ErrGuestAlreadyPaired
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return db.TelegramGuestGrant{}, fmt.Errorf("check member binding: %w", err)
	}
	existing, err := q.GetTelegramGuestGrant(ctx, db.GetTelegramGuestGrantParams{InstallationID: installationID, TelegramUserID: telegramUserID})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return db.TelegramGuestGrant{}, fmt.Errorf("load guest grant: %w", err)
	}
	shadowID := existing.ShadowUserID
	if err == nil {
		if existing.RevokedAt.Valid == false {
			return db.TelegramGuestGrant{}, ErrGuestAlreadyPaired
		}
		if existing.WorkspaceID != inst.WorkspaceID || existing.AgentID != inst.AgentID {
			return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
		}
		if _, err = q.GetShadowUser(ctx, shadowID); err != nil {
			return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
		}
	} else {
		shadowID, err = guestUUID()
		if err != nil {
			return db.TelegramGuestGrant{}, err
		}
		if _, err = q.CreateShadowUser(ctx, db.CreateShadowUserParams{ID: shadowID, Name: invite.Alias}); err != nil {
			return db.TelegramGuestGrant{}, fmt.Errorf("create shadow user: %w", err)
		}
	}
	grant, err := q.UpsertTelegramGuestGrant(ctx, db.UpsertTelegramGuestGrantParams{
		InstallationID: installationID, WorkspaceID: inst.WorkspaceID, AgentID: inst.AgentID,
		TelegramUserID: telegramUserID, ShadowUserID: shadowID, Alias: invite.Alias,
		TelegramDisplayName: displayName, InviteID: invite.ID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return db.TelegramGuestGrant{}, ErrGuestAlreadyPaired
	}
	if err != nil {
		return db.TelegramGuestGrant{}, fmt.Errorf("upsert guest grant: %w", err)
	}
	if _, err = q.ConsumeTelegramGuestInvite(ctx, db.ConsumeTelegramGuestInviteParams{ID: invite.ID, InstallationID: installationID, CodeHash: invite.CodeHash}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
		}
		return db.TelegramGuestGrant{}, fmt.Errorf("consume guest invitation: %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return db.TelegramGuestGrant{}, fmt.Errorf("commit guest redemption: %w", err)
	}
	return grant, nil
}

func lockGuestInstallation(ctx context.Context, tx pgx.Tx, id pgtype.UUID) (db.ChannelInstallation, error) {
	var inst db.ChannelInstallation
	err := tx.QueryRow(ctx, `SELECT id, workspace_id, agent_id, status, channel_type FROM channel_installation WHERE id = $1 FOR UPDATE`, id).
		Scan(&inst.ID, &inst.WorkspaceID, &inst.AgentID, &inst.Status, &inst.ChannelType)
	if err != nil {
		return inst, fmt.Errorf("lock guest installation: %w", err)
	}
	if inst.Status != "active" || inst.ChannelType != string(TypeTelegram) {
		return inst, ErrGuestInviteInvalid
	}
	return inst, nil
}

func validGuestCode(code string) bool {
	if len(code) != guestCodeLength {
		return false
	}
	for _, c := range code {
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// guestPairCommand recognizes long-code attempts even when malformed, so the
// secret never falls through to chat history. /start pair stays member linking.
func guestPairCommand(text, _ string) (string, bool) {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return "", false
	}
	command := fields[0]
	// A command directed at another bot still contains a secret. Consume it
	// instead of allowing the normalized text to enter chat or recent context.
	command, _, _ = strings.Cut(command, "@")
	if command != "/pair" && command != "/start" {
		return "", false
	}
	if len(fields) == 1 || (command == "/start" && len(fields) == 2 && fields[1] == "pair") {
		return "", false
	}
	if len(fields) != 2 || !validGuestCode(fields[1]) {
		return "", true
	}
	return fields[1], true
}

// guestPairRedaction replaces every secret-bearing token in context text.
const guestPairRedaction = "[redacted]"

type pairToken struct {
	start, end int
	word       string
}

// pairTokens splits text on whitespace while keeping byte offsets, so a
// redaction can replace one token without reflowing the rest of the message.
func pairTokens(text string) []pairToken {
	var out []pairToken
	start := -1
	for i, r := range text {
		if unicode.IsSpace(r) {
			if start >= 0 {
				out = append(out, pairToken{start: start, end: i, word: text[start:i]})
				start = -1
			}
			continue
		}
		if start < 0 {
			start = i
		}
	}
	if start >= 0 {
		out = append(out, pairToken{start: start, end: len(text), word: text[start:]})
	}
	return out
}

// pairCommandName normalizes "/Pair@SomeBot," to "/pair". Surrounding
// punctuation and the bot suffix are ignored so quoting or addressing a
// command cannot hide it.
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

// deepLinkStartSecret reports a t.me "?start=<value>" parameter whose value is
// anything but the member-linking "pair" payload. The owner UI hands out the
// guest invitation as exactly such a link, so a pasted link is a secret.
func deepLinkStartSecret(word string) bool {
	// ASCII-only folding keeps byte offsets aligned with word.
	lower := asciiLower(word)
	telegramLink := strings.Contains(lower, "t.me/") || strings.Contains(lower, "telegram.me/") ||
		strings.Contains(lower, "telegram.dog/") || strings.Contains(lower, "tg://")
	for offset := 0; ; {
		i := strings.Index(lower[offset:], "start=")
		if i < 0 {
			return false
		}
		i += offset
		offset = i + len("start=")
		if i > 0 && isTelegramUsernameByte(lower[i-1]) {
			// "restart=" or "mystart=" is not the start parameter.
			continue
		}
		value := lower[offset:]
		if end := strings.IndexAny(value, "&#"); end >= 0 {
			value = value[:end]
		}
		// Case is significant in the code itself, so test the original bytes.
		value = pairArgument(word[offset : offset+len(value)])
		if value == "" || strings.EqualFold(value, "pair") {
			continue
		}
		if telegramLink || validGuestCode(value) {
			return true
		}
	}
}

// codeLike is a loose invitation-code shape that also covers truncated or
// mistyped codes: a long run of the code alphabet.
func codeLike(s string) bool {
	if len(s) < 16 {
		return false
	}
	for _, c := range s {
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

// scanGuestPairSecrets finds pairing secrets anywhere in a line, not only as
// its first token: "@bot /pair <code>", "please /pair <code>", a pasted
// deep link and malformed codes are all attempts. Bare "/start", "/pair" with
// no argument and "/start pair" (member linking) carry no secret.
func scanGuestPairSecrets(text string) (attempt bool, secret []pairToken) {
	tokens := pairTokens(text)
	mark := make([]bool, len(tokens))
	leading := true
	for i, tok := range tokens {
		// A command is "leading" when only @mentions precede it, as in
		// "@bot /start <code>". There every argument is an attempt; mid-sentence
		// "/start" only counts when its argument looks like a code, so prose
		// such as "type /start to begin" is not swallowed.
		atLeading := leading
		if !strings.HasPrefix(tok.word, "@") {
			leading = false
		}
		switch pairCommandName(tok.word) {
		case "/pair":
			if i+1 < len(tokens) {
				attempt = true
				mark[i+1] = true
			}
		case "/start":
			if i+1 >= len(tokens) {
				break
			}
			arg := pairArgument(tokens[i+1].word)
			if !strings.EqualFold(arg, "pair") {
				if atLeading || codeLike(arg) {
					attempt = true
					mark[i+1] = true
				}
			} else if i+2 < len(tokens) && (atLeading || codeLike(pairArgument(tokens[i+2].word))) {
				// "/start pair <x>" is not the member-linking payload; fail
				// closed in case <x> is a code.
				attempt = true
				mark[i+2] = true
			}
		}
		if deepLinkStartSecret(tok.word) {
			attempt = true
			mark[i] = true
		}
	}
	for i, m := range mark {
		if m {
			secret = append(secret, tokens[i])
		}
	}
	return attempt, secret
}

// isGuestPairAttempt reports whether a message text or caption carries a
// pairing command anywhere. Such a message must be consumed before any
// translation, recent-context buffering, audit or agent dispatch.
func isGuestPairAttempt(texts ...string) bool {
	for _, text := range texts {
		if attempt, _ := scanGuestPairSecrets(text); attempt {
			return true
		}
	}
	return false
}

// redactGuestPairSecrets replaces pairing secrets in text that is about to
// become agent context (a quoted message or a recent-context entry). Telegram
// echoes a replied-to message in full, so a code swallowed when it was sent
// can still arrive here.
//
// A bare token with the exact invitation-code shape is redacted too: a code
// pasted without a command ("here: <code>") would otherwise reach the group
// window, the transcript and the agent, where another member could redeem it.
// Such a message is not a pairing attempt and is never redeemed.
func redactGuestPairSecrets(text string) string {
	_, secret := scanGuestPairSecrets(text)
	if len(secret) == 0 {
		return redactBareGuestCodes(text)
	}
	var b strings.Builder
	last := 0
	for _, tok := range secret {
		b.WriteString(text[last:tok.start])
		b.WriteString(guestPairRedaction)
		last = tok.end
	}
	b.WriteString(text[last:])
	return redactBareGuestCodes(b.String())
}

// redactBareGuestCodes replaces every maximal run of the base64url alphabet
// that may hold an issued code (32 random bytes, unpadded: 43 characters),
// see bareGuestCodeRun. Any other character delimits a run, so surrounding
// punctuation survives; hashes and long identifiers are untouched.
func redactBareGuestCodes(text string) string {
	var b strings.Builder
	last, start := 0, -1
	flush := func(end int) {
		if start >= 0 && bareGuestCodeRun(text[start:end]) {
			b.WriteString(text[last:start])
			b.WriteString(guestPairRedaction)
			last = end
		}
		start = -1
	}
	for i := 0; i < len(text); i++ {
		if isGuestCodeByte(text[i]) {
			if start < 0 {
				start = i
			}
			continue
		}
		flush(i)
	}
	flush(len(text))
	if last == 0 {
		return text
	}
	b.WriteString(text[last:])
	return b.String()
}

const guestCodeLength = 43

// maxGluedGuestCodeRun bounds how long an alphabet run may be and still be
// treated as a code glued to neighbouring '-'/'_'-joined words ("join-<code>",
// "invite_<code>_x"). 96 leaves room for a code plus ~50 characters of
// attached word; longer runs are left alone so long opaque identifiers
// (tokens, signatures) in ordinary chat are not mangled.
const maxGluedGuestCodeRun = 96

// bareGuestCodeRun reports whether one maximal base64url run may hold an
// invitation code. Exactly 43 characters is the code itself. A longer run
// (up to maxGluedGuestCodeRun) necessarily contains a 43-character window of
// the alphabet; it is redacted whole when it also has both upper- and
// lower-case letters, which every random code has with overwhelming
// probability (missing either: ~2e-10). That spares the common false
// positives of this length: lower-case hex digests (SHA-256 is 64) and
// kebab/snake-case identifiers.
func bareGuestCodeRun(run string) bool {
	if len(run) == guestCodeLength {
		return true
	}
	if len(run) < guestCodeLength || len(run) > maxGluedGuestCodeRun {
		return false
	}
	var upper, lower bool
	for i := 0; i < len(run); i++ {
		c := run[i]
		upper = upper || c >= 'A' && c <= 'Z'
		lower = lower || c >= 'a' && c <= 'z'
	}
	return upper && lower
}

func isGuestCodeByte(c byte) bool {
	return c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-'
}

// ResolveGuest does not grant workspace membership. The caller must first
// resolve a member binding; an invalid binding must never fall through here.
func (s *GuestService) ResolveGuest(ctx context.Context, installationID pgtype.UUID, telegramUserID string) (db.TelegramGuestGrant, error) {
	grant, err := s.q.GetTelegramGuestGrant(ctx, db.GetTelegramGuestGrantParams{InstallationID: installationID, TelegramUserID: telegramUserID})
	if err != nil {
		return db.TelegramGuestGrant{}, err
	}
	if grant.RevokedAt.Valid {
		return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
	}
	active, err := s.Active(ctx, installationID, grant.ShadowUserID, grant.GrantGeneration)
	if err != nil {
		return db.TelegramGuestGrant{}, err
	}
	if !active {
		return db.TelegramGuestGrant{}, ErrGuestInviteInvalid
	}
	return grant, nil
}

// Active fails closed on every missing or mismatched grant, installation or
// shadow row. Callers must propagate database errors rather than retry as member.
func (s *GuestService) Active(ctx context.Context, installationID, shadowID pgtype.UUID, generation int64) (bool, error) {
	if generation <= 0 {
		return false, nil
	}
	return s.q.CheckTelegramGuestGrant(ctx, db.CheckTelegramGuestGrantParams{
		InstallationID: installationID, ShadowUserID: shadowID, GrantGeneration: generation,
	})
}

const (
	guestAttemptWindow     = 15 * time.Minute
	guestAttemptRetention  = 24 * time.Hour
	guestAttemptPruneEvery = 10 * time.Minute
)

// Pairing failure thresholds per guestAttemptWindow. They only feed an
// operator warning: invite codes carry 256 bits of entropy, so brute force is
// not the risk, and refusing on a shared counter would let anyone who spends
// it lock every legitimate guest out.
const (
	guestPairSenderLimit              = 5
	guestPairInstallationFailureLimit = 300
	guestPairGlobalFailureLimit       = 2000
)

// AdmitPairAttempt charges the sender's own budget before any invitation
// lookup, counting rejected attempts too. Only the sender budget can refuse an
// attempt. The increment is a single atomic upsert, so concurrent attempts
// from one sender cannot slip past it. No raw sender or code enters
// persistent rate-limit state. A database error denies redemption.
func (s *GuestService) AdmitPairAttempt(ctx context.Context, installationID pgtype.UUID, telegramUserID string) error {
	if !installationID.Valid || telegramUserID == "" || s.attempts == nil {
		return ErrGuestThrottled
	}
	s.pruneAttempts(ctx)
	attempts, err := s.countAttempt(ctx, "sender:"+installationID.String()+":"+telegramUserID)
	if err != nil {
		return fmt.Errorf("count guest pairing attempt: %w", err)
	}
	if attempts > guestPairSenderLimit {
		return ErrGuestThrottled
	}
	return nil
}

// RecordPairFailure counts a failed redemption against the installation and
// global windows and returns the first scope ("installation" or "global")
// past its threshold, or "". It never refuses anything.
func (s *GuestService) RecordPairFailure(ctx context.Context, installationID pgtype.UUID) (string, error) {
	if !installationID.Valid || s.attempts == nil {
		return "", nil
	}
	exceeded := ""
	for _, scope := range []struct {
		name, key string
		limit     int32
	}{
		{"installation", "installation:" + installationID.String(), guestPairInstallationFailureLimit},
		{"global", "global", guestPairGlobalFailureLimit},
	} {
		failures, err := s.countAttempt(ctx, scope.key)
		if err != nil {
			return exceeded, fmt.Errorf("count guest pairing failure: %w", err)
		}
		if exceeded == "" && failures > scope.limit {
			exceeded = scope.name
		}
	}
	return exceeded, nil
}

func (s *GuestService) countAttempt(ctx context.Context, key string) (int32, error) {
	return s.attempts.CountTelegramGuestAttempt(ctx, db.CountTelegramGuestAttemptParams{
		ScopeHash:   hashBindingToken(key),
		WindowStart: pgtype.Timestamptz{Time: s.now().UTC().Truncate(guestAttemptWindow), Valid: true},
	})
}

// pruneAttempts deletes closed windows at most once per guestAttemptPruneEvery
// in this process. Best effort: a failure only delays cleanup and never
// affects admission.
func (s *GuestService) pruneAttempts(ctx context.Context) {
	now := s.now()
	last := s.lastPrune.Load()
	if last != 0 && now.Sub(time.Unix(0, last)) < guestAttemptPruneEvery {
		return
	}
	if !s.lastPrune.CompareAndSwap(last, now.UnixNano()) {
		return
	}
	_, _ = s.attempts.DeleteExpiredTelegramGuestAttempts(ctx, pgtype.Timestamptz{Time: now.UTC().Add(-guestAttemptRetention), Valid: true})
}
