package zalo

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	"github.com/multica-ai/multica/server/internal/util"
	"github.com/multica-ai/multica/server/internal/util/secretbox"
	"github.com/multica-ai/multica/server/internal/zbs/lifecycle"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// This file is the Zalo install backend, mirroring slack/install.go +
// byo_install.go: the workspace admin creates a bot and pastes
// its token into Multica. The InstallService owns the at-rest encryption of
// the token — no caller can write a channel_installation with a plaintext
// token — plus the shared persist transaction and the list / get / revoke
// management surface.

var (
	// ErrInstallationNotFound surfaces "no row matches in this workspace".
	ErrInstallationNotFound = errors.New("zalo installation not found")
	// ErrInvalidBotToken is returned when the pasted token is malformed
	// mapped to 400 by the handler.
	ErrInvalidBotToken = errors.New("zalo: invalid bot token")
	// ErrCredentialsRejected means Zalo itself rejected the token. Keep it
	// distinct from an unreachable API so users are never told to rotate a
	// valid credential because the deployment's proxy or network is down.
	ErrCredentialsRejected = errors.New("zalo: Zalo rejected this bot token")
	// ErrCredentialsUnverifiable means Multica could not complete the live
	// Zalo check. The token has not been persisted or changed.
	ErrCredentialsUnverifiable = errors.New("zalo: could not reach Zalo to verify this bot")
	// ErrBotOwnedByAnotherWorkspace: the pasted bot is already connected to a
	// live owner in a DIFFERENT Multica workspace.
	ErrBotOwnedByAnotherWorkspace = errors.New("zalo: this bot is already connected to a different Multica workspace")
	// ErrBotOwnedBySameWorkspace: the bot is already connected to a different
	// live agent in the SAME workspace.
	ErrBotOwnedBySameWorkspace = errors.New("zalo: this bot is already connected to another agent in this workspace")
	// ErrBotOwnedByArchivedAgent: the bot's owning agent is archived.
	ErrBotOwnedByArchivedAgent = errors.New("zalo: this bot is connected to an archived agent in this workspace")
	// ErrWebhookConfigured means the bot is currently managed by an outgoing
	// webhook. Long polling and webhooks are mutually exclusive, so do not
	// silently delete another integration's webhook during installation.
	ErrWebhookConfigured = errors.New("zalo: bot has an outgoing webhook configured")
)

// installQueries is the slice of generated queries InstallService needs,
// interface-shaped so tests inject a fake (same adapter pattern as Slack).
type installQueries interface {
	WithTx(tx pgx.Tx) installQueries
	LockChannelInstallationAppIDSlot(context.Context, db.LockChannelInstallationAppIDSlotParams) error
	ClearChannelInstallationBotScopedRows(context.Context, pgtype.UUID) (db.ClearChannelInstallationBotScopedRowsRow, error)
	UpsertChannelInstallation(ctx context.Context, arg db.UpsertChannelInstallationParams) (db.ChannelInstallation, error)
	ReclaimDeadChannelInstallationByAppID(ctx context.Context, arg db.ReclaimDeadChannelInstallationByAppIDParams) (pgtype.UUID, error)
	GetChannelInstallationOwnerByAppID(ctx context.Context, arg db.GetChannelInstallationOwnerByAppIDParams) (db.GetChannelInstallationOwnerByAppIDRow, error)
	ListChannelInstallationsByWorkspace(ctx context.Context, arg db.ListChannelInstallationsByWorkspaceParams) ([]db.ChannelInstallation, error)
	GetChannelInstallationInWorkspace(ctx context.Context, arg db.GetChannelInstallationInWorkspaceParams) (db.ChannelInstallation, error)
	SetChannelInstallationStatus(ctx context.Context, arg db.SetChannelInstallationStatusParams) error
	RevokeOpenZaloGuestInvitesForInstallation(ctx context.Context, arg db.RevokeOpenZaloGuestInvitesForInstallationParams) error
	RevokeZaloGuestGrantsForInstallation(ctx context.Context, arg db.RevokeZaloGuestGrantsForInstallationParams) error
}

type dbInstallQueries struct{ *db.Queries }

func (q dbInstallQueries) WithTx(tx pgx.Tx) installQueries {
	return dbInstallQueries{q.Queries.WithTx(tx)}
}

// InstallService owns the at-rest encryption of the bot token and the install
// transaction. The box MUST be non-nil (we refuse plaintext storage even in
// dev).
type InstallService struct {
	box        *secretbox.Box
	q          installQueries
	tx         engine.TxStarter
	httpClient *http.Client
	logger     *slog.Logger

	// apiBase overrides the Bot API host for the getMe validation call (tests
	// point it at an httptest server). Empty uses the real API.
	apiBase string
}

// NewInstallService binds the service to queries, a tx starter, and an
// encryption box.
func NewInstallService(q *db.Queries, tx engine.TxStarter, box *secretbox.Box, logger *slog.Logger) (*InstallService, error) {
	if q == nil {
		return nil, errors.New("zalo: InstallService requires queries")
	}
	return newInstallService(dbInstallQueries{q}, tx, box, logger)
}

func newInstallService(q installQueries, tx engine.TxStarter, box *secretbox.Box, logger *slog.Logger) (*InstallService, error) {
	if box == nil {
		return nil, errors.New("zalo: InstallService requires a non-nil secretbox.Box")
	}
	if q == nil {
		return nil, errors.New("zalo: InstallService requires queries")
	}
	if tx == nil {
		return nil, errors.New("zalo: InstallService requires a tx starter")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &InstallService{
		box:        box,
		q:          q,
		tx:         tx,
		httpClient: newCredentialVerificationClient(),
		logger:     logger,
	}, nil
}

// RegisterParams are the inputs for a bot install: the agent this bot
// represents, who is installing, and the pasted Zalo bot token.
type RegisterParams struct {
	WorkspaceID pgtype.UUID
	AgentID     pgtype.UUID
	InitiatorID pgtype.UUID
	BotToken    string
}

// Register installs a user-supplied Zalo bot for an agent: validate the
// token live via getMe (which also yields the bot's username for @-mention
// detection), encrypt the token at rest, and persist the installation keyed
// by (workspace, agent) with the bot id in the routing slot.
func (s *InstallService) Register(ctx context.Context, p RegisterParams) (db.ChannelInstallation, error) {
	token := strings.TrimSpace(p.BotToken)
	if err := validateBotToken(token); err != nil {
		return db.ChannelInstallation{}, err
	}
	api := newBotAPI(s.apiBase, token, s.httpClient)
	me, err := api.GetMe(ctx)
	if err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("zalo getMe: %w", classifyCredentialVerificationError(err))
	}
	if me.ID == "" {
		return db.ChannelInstallation{}, fmt.Errorf("%w: response has no bot id", ErrCredentialsRejected)
	}
	webhook, err := api.GetWebhookInfo(ctx)
	if err != nil {
		// Zalo answers 404 when the bot has no webhook record yet — a bot that
		// was never given a webhook, not a webhook conflict and not an
		// unverifiable credential. getMe already succeeded above, so treat it
		// as "no webhook configured" and continue.
		var apiErr *apiError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusNotFound {
			return db.ChannelInstallation{}, fmt.Errorf("zalo getWebhookInfo: %w", classifyCredentialVerificationError(err))
		}
		s.logger.WarnContext(ctx, "zalo: getWebhookInfo returned 404; treating as no webhook", "bot_id", string(me.ID))
		webhook = WebhookInfo{}
	}
	if webhook.URL != "" {
		return db.ChannelInstallation{}, ErrWebhookConfigured
	}

	sealed, err := s.box.Seal([]byte(token))
	if err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("encrypt zalo bot token: %w", err)
	}
	cfgJSON, err := json.Marshal(installConfig{
		AppID:             string(me.ID),
		BotName:           me.DisplayName,
		AccountName:       me.AccountName,
		BotTokenEncrypted: base64.StdEncoding.EncodeToString(sealed),
	})
	if err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("encode zalo installation config: %w", err)
	}
	return s.persistInstall(ctx, installPersist{
		wsID:        p.WorkspaceID,
		agentID:     p.AgentID,
		installerID: p.InitiatorID,
		appIDKey:    string(me.ID),
		configJSON:  cfgJSON,
	})
}

// classifyCredentialVerificationError separates Zalo's authoritative
// credential rejection from failures where no verdict was obtained. getMe and
// getWebhookInfo use the same classifier so a proxy outage at either step has
// the same user-facing next action.
func classifyCredentialVerificationError(err error) error {
	var apiErr *apiError
	if errors.As(err, &apiErr) && apiErr.Code == http.StatusUnauthorized {
		return fmt.Errorf("%w: %v", ErrCredentialsRejected, err)
	}
	return fmt.Errorf("%w: %v", ErrCredentialsUnverifiable, err)
}

// installPersist carries the resolved fields persistInstall writes.
type installPersist struct {
	wsID        pgtype.UUID
	agentID     pgtype.UUID
	installerID pgtype.UUID
	appIDKey    string
	configJSON  []byte
}

const pgUniqueViolation = "23505"

const credentialVerificationTimeout = 15 * time.Second

// nextInstallGeneration preserves queued inbound updates across a live
// same-bot credential rotation. Reinstall after revoke and a bot swap get a
// new epoch, making any prior queued update obsolete.
func nextInstallGeneration(installs []db.ChannelInstallation, agentID pgtype.UUID, appID string) string {
	for _, inst := range installs {
		if inst.AgentID == agentID && inst.Status == "active" && DecodePublicConfig(inst.Config).BotID == appID {
			return installGeneration(inst.Config)
		}
	}
	return uuid.NewString()
}

func newCredentialVerificationClient() *http.Client {
	return &http.Client{Timeout: credentialVerificationTimeout}
}

// persistInstall upserts the installation keyed by (workspace_id, agent_id,
// channel_type): ONE Zalo bot per agent. A unique violation on the
// (channel_type, app_id) routing index means the pasted bot is already
// connected to a different live agent or workspace — refuse rather than
// steal, with the accurate conflict message (same policy as Slack #4810).
// agentInstallLockNamespace keys the per-agent install advisory lock apart
// from every channel's app-ID routing slot namespace.
const agentInstallLockNamespace = "zalo:agent-installation"

func (s *InstallService) persistInstall(ctx context.Context, p installPersist) (db.ChannelInstallation, error) {
	tx, err := s.tx.Begin(ctx)
	if err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("begin install tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)

	// Lock order is fixed: the agent's installation row first, then the bot's
	// routing slot. The slot lock alone only serializes installs of the SAME
	// bot; two concurrent swaps of one agent to different bots would otherwise
	// both read the stale previous config and skip clearing old bot routes.
	if err := qtx.LockChannelInstallationAppIDSlot(ctx, db.LockChannelInstallationAppIDSlotParams{
		ChannelType: agentInstallLockNamespace,
		AppID:       util.UUIDToString(p.wsID) + ":" + util.UUIDToString(p.agentID),
	}); err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("lock zalo agent installation: %w", err)
	}
	if err := qtx.LockChannelInstallationAppIDSlot(ctx, db.LockChannelInstallationAppIDSlotParams{
		ChannelType: string(TypeZalo), AppID: p.appIDKey,
	}); err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("lock zalo bot routing slot: %w", err)
	}

	// Workspace delete locks the parent before deleting installation rows.
	// Take its KEY SHARE lock before reclaiming a dead bot owner too.
	if _, err := tx.Exec(ctx, `SELECT id FROM workspace WHERE id = $1 FOR KEY SHARE`, p.wsID); err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("lock zalo installation workspace: %w", err)
	}

	// Free the routing slot from any DEAD prior owner before the upsert.
	if _, err := qtx.ReclaimDeadChannelInstallationByAppID(ctx, db.ReclaimDeadChannelInstallationByAppIDParams{
		ChannelType: string(TypeZalo),
		AppID:       p.appIDKey,
		WorkspaceID: p.wsID,
		AgentID:     p.agentID,
	}); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return db.ChannelInstallation{}, fmt.Errorf("reclaim dead zalo installation: %w", err)
	}

	// Inbox dispatch holds FOR SHARE on this row through routing. Take the
	// exclusive lock before clearing routes (not just during the later upsert),
	// so an accepted old-generation turn either finishes before the swap or
	// sees the new generation and is refused.
	if _, err := tx.Exec(ctx, `SELECT id FROM channel_installation
		WHERE workspace_id = $1 AND agent_id = $2 AND channel_type = 'zalo' FOR UPDATE`, p.wsID, p.agentID); err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("lock current zalo installation: %w", err)
	}

	// A different bot reuses this installation ID. Clear bot-scoped routes
	// before rewriting config, while retaining chat history and audit rows.
	carried, err := qtx.ListChannelInstallationsByWorkspace(ctx, db.ListChannelInstallationsByWorkspaceParams{
		WorkspaceID: p.wsID, ChannelType: string(TypeZalo),
	})
	if err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("read current zalo installation: %w", err)
	}
	generation := nextInstallGeneration(carried, p.agentID, p.appIDKey)
	for _, previous := range carried {
		if previous.AgentID != p.agentID {
			continue
		}
		if DecodePublicConfig(previous.Config).BotID == p.appIDKey {
			// Revoke drops outbound. Reinstalling the same bot must not let a
			// worker that was down during revoke deliver an answer queued under
			// the revoked installation; live credential rotation keeps them.
			if previous.Status != "active" {
				tag, err := tx.Exec(ctx, `DELETE FROM channel_task_delivery WHERE installation_id = $1 AND channel_type = 'zalo'`, previous.ID)
				if err != nil {
					return db.ChannelInstallation{}, fmt.Errorf("clear revoked zalo replies: %w", err)
				}
				if tag.RowsAffected() > 0 {
					s.logger.InfoContext(ctx, "zalo: reinstall dropped replies queued before revoke", "task_deliveries_dropped", tag.RowsAffected())
				}
			}
			continue
		}
		// Guest grants and open invites stay, matching Telegram: a swap is the
		// same connection under new credentials. Grants are keyed by sender ID,
		// so one whose ID is not reused by the new bot simply never matches;
		// only Revoke (uninstall) tombstones guest access.
		cleared, err := qtx.ClearChannelInstallationBotScopedRows(ctx, previous.ID)
		if err != nil {
			return db.ChannelInstallation{}, fmt.Errorf("clear previous zalo bot routes: %w", err)
		}
		s.logger.InfoContext(ctx, "zalo: bot swap cleared previous bot routes",
			"user_bindings", cleared.UserBindings,
			"chat_session_bindings", cleared.ChatSessionBindings,
			"task_deliveries_dropped", cleared.TaskDeliveries,
			"outbound_messages_dropped", cleared.OutboundMessages)
		break
	}

	var config installConfig
	if err := json.Unmarshal(p.configJSON, &config); err != nil {
		return db.ChannelInstallation{}, errors.New("zalo: invalid installation config")
	}
	config.Generation = generation
	config.ShareLink = shareLinkToCarry(carried, p.agentID, p.appIDKey)
	p.configJSON, err = json.Marshal(config)
	if err != nil {
		return db.ChannelInstallation{}, errors.New("zalo: encode installation config")
	}

	inst, err := qtx.UpsertChannelInstallation(ctx, db.UpsertChannelInstallationParams{
		WorkspaceID:     p.wsID,
		AgentID:         p.agentID,
		ChannelType:     string(TypeZalo),
		Config:          p.configJSON,
		InstallerUserID: p.installerID,
	})
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation {
			return db.ChannelInstallation{}, s.liveOwnerConflictErr(ctx, p.wsID, p.appIDKey)
		}
		return db.ChannelInstallation{}, fmt.Errorf("upsert zalo installation: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("commit zalo install: %w", err)
	}
	return inst, nil
}

// liveOwnerConflictErr classifies who holds the routing slot so the handler
// renders an accurate message.
func (s *InstallService) liveOwnerConflictErr(ctx context.Context, requestingWorkspaceID pgtype.UUID, appID string) error {
	owner, err := s.q.GetChannelInstallationOwnerByAppID(ctx, db.GetChannelInstallationOwnerByAppIDParams{
		ChannelType: string(TypeZalo),
		AppID:       appID,
	})
	if err != nil {
		return ErrBotOwnedByAnotherWorkspace
	}
	switch {
	case owner.WorkspaceID != requestingWorkspaceID:
		return ErrBotOwnedByAnotherWorkspace
	case owner.AgentArchivedAt.Valid:
		return ErrBotOwnedByArchivedAgent
	default:
		return ErrBotOwnedBySameWorkspace
	}
}

// ListByWorkspace returns every Zalo installation in the workspace, for
// the management surface.
func (s *InstallService) ListByWorkspace(ctx context.Context, wsID pgtype.UUID) ([]db.ChannelInstallation, error) {
	return s.q.ListChannelInstallationsByWorkspace(ctx, db.ListChannelInstallationsByWorkspaceParams{
		WorkspaceID: wsID,
		ChannelType: string(TypeZalo),
	})
}

// GetInWorkspace is the workspace-scoped lookup so a forged installation id
// from another workspace returns NotFound instead of leaking existence.
func (s *InstallService) GetInWorkspace(ctx context.Context, id, wsID pgtype.UUID) (db.ChannelInstallation, error) {
	inst, err := s.q.GetChannelInstallationInWorkspace(ctx, db.GetChannelInstallationInWorkspaceParams{
		ID:          id,
		WorkspaceID: wsID,
		ChannelType: string(TypeZalo),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return db.ChannelInstallation{}, ErrInstallationNotFound
		}
		return db.ChannelInstallation{}, err
	}
	return inst, nil
}

// Revoke flips status to 'revoked'. The row is preserved for audit; existing
// chat sessions stay in Multica. The Supervisor stops supervising the
// installation, so its polling loop winds down and outbound drops too.
// Guest invitations and grants are tombstoned in the same transaction, so a
// later same-bot reinstall never silently reactivates guest access.
func (s *InstallService) Revoke(ctx context.Context, id, revokedBy pgtype.UUID) error {
	if !revokedBy.Valid {
		return errors.New("zalo: revoke requires actor")
	}
	tx, err := s.tx.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin zalo revoke: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	qtx := s.q.WithTx(tx)
	if err := qtx.SetChannelInstallationStatus(ctx, db.SetChannelInstallationStatusParams{
		ID:     id,
		Status: "revoked",
	}); err != nil {
		return fmt.Errorf("revoke zalo installation: %w", err)
	}
	if err := lifecycle.RevokeZaloInstallationGuests(ctx, qtx, id, revokedBy); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit zalo revoke: %w", err)
	}
	return nil
}
