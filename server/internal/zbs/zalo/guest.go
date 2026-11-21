package zalo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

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
	ErrGuestInviteInvalid = errors.New("zalo: invitation invalid or expired")
	ErrGuestOwnerRequired = errors.New("zalo: agent owner required")
	// ErrGuestAgentNotShared: guests follow the agent invocation policy as
	// ordinary members, so only an agent shared with the whole workspace can
	// have guests. Issuing an invite for any other agent is refused.
	ErrGuestAgentNotShared = errors.New("zalo: agent is not shared with the whole workspace")
	ErrGuestAlreadyPaired  = errors.New("zalo: sender already paired")
	ErrGuestThrottled      = errors.New("zalo: pairing temporarily unavailable")
)

type GuestInviteWithCode struct {
	Invite db.ZaloGuestInvite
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
	CountZaloGuestAttempt(context.Context, db.CountZaloGuestAttemptParams) (int32, error)
	DeleteExpiredZaloGuestAttempts(context.Context, pgtype.Timestamptz) (int64, error)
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
	invite, err := q.CreateZaloGuestInvite(ctx, db.CreateZaloGuestInviteParams{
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
func (s *GuestService) Redeem(ctx context.Context, installationID pgtype.UUID, zaloUserID, code, displayName string) (db.ZaloGuestGrant, error) {
	if !validGuestCode(code) || strings.TrimSpace(zaloUserID) == "" {
		return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
	}
	tx, err := s.tx.Begin(ctx)
	if err != nil {
		return db.ZaloGuestGrant{}, fmt.Errorf("begin guest redemption: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := s.q.WithTx(tx)
	inst, err := lockGuestInstallation(ctx, tx, installationID)
	if err != nil {
		return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
	}
	invite, err := q.LockZaloGuestInviteByCode(ctx, db.LockZaloGuestInviteByCodeParams{InstallationID: installationID, CodeHash: hashBindingToken(code)})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
		}
		return db.ZaloGuestGrant{}, fmt.Errorf("lock guest invitation: %w", err)
	}
	if invite.ConsumedAt.Valid || invite.RevokedAt.Valid || !invite.ExpiresAt.Valid || !invite.ExpiresAt.Time.After(s.now()) || invite.WorkspaceID != inst.WorkspaceID || invite.AgentID != inst.AgentID {
		return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
	}
	var currentOwner pgtype.UUID
	var archivedAt pgtype.Timestamptz
	var permissionMode string
	err = tx.QueryRow(ctx, `SELECT owner_id, archived_at, permission_mode FROM agent WHERE id = $1 AND workspace_id = $2 FOR SHARE`, inst.AgentID, inst.WorkspaceID).
		Scan(&currentOwner, &archivedAt, &permissionMode)
	if err != nil || archivedAt.Valid || currentOwner != invite.IssuedByUserID {
		return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
	}
	// The owner may have narrowed the agent since issuing the invite. Pairing
	// a guest the engine would then ignore helps no one; refuse and roll back
	// so the invite stays usable once the agent is shared again.
	shared, err := service.GuestMayInvokeAgent(ctx, q, db.Agent{ID: inst.AgentID, WorkspaceID: inst.WorkspaceID, PermissionMode: permissionMode})
	if err != nil {
		return db.ZaloGuestGrant{}, fmt.Errorf("check guest invocation policy: %w", err)
	}
	if !shared {
		return db.ZaloGuestGrant{}, ErrGuestAgentNotShared
	}
	if _, err = q.GetMemberByUserAndWorkspace(ctx, db.GetMemberByUserAndWorkspaceParams{UserID: invite.IssuedByUserID, WorkspaceID: inst.WorkspaceID}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
		}
		return db.ZaloGuestGrant{}, fmt.Errorf("check guest invitation issuer membership: %w", err)
	}
	_, err = q.GetChannelUserBindingByUserID(ctx, db.GetChannelUserBindingByUserIDParams{InstallationID: installationID, ChannelUserID: zaloUserID})
	if err == nil {
		return db.ZaloGuestGrant{}, ErrGuestAlreadyPaired
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return db.ZaloGuestGrant{}, fmt.Errorf("check member binding: %w", err)
	}
	existing, err := q.GetZaloGuestGrant(ctx, db.GetZaloGuestGrantParams{InstallationID: installationID, ZaloUserID: zaloUserID})
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return db.ZaloGuestGrant{}, fmt.Errorf("load guest grant: %w", err)
	}
	shadowID := existing.ShadowUserID
	if err == nil {
		if existing.RevokedAt.Valid == false {
			return db.ZaloGuestGrant{}, ErrGuestAlreadyPaired
		}
		if existing.WorkspaceID != inst.WorkspaceID || existing.AgentID != inst.AgentID {
			return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
		}
		if _, err = q.GetShadowUser(ctx, shadowID); err != nil {
			return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
		}
	} else {
		shadowID, err = guestUUID()
		if err != nil {
			return db.ZaloGuestGrant{}, err
		}
		if _, err = q.CreateShadowUser(ctx, db.CreateShadowUserParams{ID: shadowID, Name: invite.Alias}); err != nil {
			return db.ZaloGuestGrant{}, fmt.Errorf("create shadow user: %w", err)
		}
	}
	grant, err := q.UpsertZaloGuestGrant(ctx, db.UpsertZaloGuestGrantParams{
		InstallationID: installationID, WorkspaceID: inst.WorkspaceID, AgentID: inst.AgentID,
		ZaloUserID: zaloUserID, ShadowUserID: shadowID, Alias: invite.Alias,
		ZaloDisplayName: displayName, InviteID: invite.ID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return db.ZaloGuestGrant{}, ErrGuestAlreadyPaired
	}
	if err != nil {
		return db.ZaloGuestGrant{}, fmt.Errorf("upsert guest grant: %w", err)
	}
	if _, err = q.ConsumeZaloGuestInvite(ctx, db.ConsumeZaloGuestInviteParams{ID: invite.ID, InstallationID: installationID, CodeHash: invite.CodeHash}); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
		}
		return db.ZaloGuestGrant{}, fmt.Errorf("consume guest invitation: %w", err)
	}
	if err = tx.Commit(ctx); err != nil {
		return db.ZaloGuestGrant{}, fmt.Errorf("commit guest redemption: %w", err)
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
	if inst.Status != "active" || inst.ChannelType != string(TypeZalo) {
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
func GuestPairCommand(text string) (string, bool) {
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

// ResolveGuest does not grant workspace membership. The caller must first
// resolve a member binding; an invalid binding must never fall through here.
func (s *GuestService) ResolveGuest(ctx context.Context, installationID pgtype.UUID, zaloUserID string) (db.ZaloGuestGrant, error) {
	grant, err := s.q.GetZaloGuestGrant(ctx, db.GetZaloGuestGrantParams{InstallationID: installationID, ZaloUserID: zaloUserID})
	if err != nil {
		return db.ZaloGuestGrant{}, err
	}
	if grant.RevokedAt.Valid {
		return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
	}
	active, err := s.Active(ctx, installationID, grant.ShadowUserID, grant.GrantGeneration)
	if err != nil {
		return db.ZaloGuestGrant{}, err
	}
	if !active {
		return db.ZaloGuestGrant{}, ErrGuestInviteInvalid
	}
	return grant, nil
}

// Active fails closed on every missing or mismatched grant, installation or
// shadow row. Callers must propagate database errors rather than retry as member.
func (s *GuestService) Active(ctx context.Context, installationID, shadowID pgtype.UUID, generation int64) (bool, error) {
	if generation <= 0 {
		return false, nil
	}
	return s.q.CheckZaloGuestGrant(ctx, db.CheckZaloGuestGrantParams{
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
func (s *GuestService) AdmitPairAttempt(ctx context.Context, installationID pgtype.UUID, zaloUserID string) error {
	if !installationID.Valid || zaloUserID == "" || s.attempts == nil {
		return ErrGuestThrottled
	}
	s.pruneAttempts(ctx)
	attempts, err := s.countAttempt(ctx, "sender:"+installationID.String()+":"+zaloUserID)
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
	return s.attempts.CountZaloGuestAttempt(ctx, db.CountZaloGuestAttemptParams{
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
	_, _ = s.attempts.DeleteExpiredZaloGuestAttempts(ctx, pgtype.Timestamptz{Time: now.UTC().Add(-guestAttemptRetention), Valid: true})
}

// guestPairRedaction replaces an invitation code in conversation text.
const guestPairRedaction = "[redacted]"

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

// redactBareGuestCodes replaces every maximal run of the base64url alphabet
// that may hold an issued code (32 random bytes, unpadded: 43 characters),
// see bareGuestCodeRun. A code pasted without a command ("here: <code>") is not a
// pairing attempt and is never redeemed, but it must not reach group recent
// context, the durable inbox, the transcript or the agent, where another
// member could redeem it. Any other character delimits a run, so surrounding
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
