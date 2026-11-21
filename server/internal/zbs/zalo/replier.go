package zalo

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	"github.com/multica-ai/multica/server/internal/util"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

const (
	msgAgentOffline  = "The agent is offline right now. Your message was received."
	msgAgentArchived = "This agent has been archived and can't respond."
	msgGroupUnbound  = "Link your Zalo account in a private chat with this bot, then return here. The agent owner can view Zalo conversations in Multica."
)

type bindingMinter interface {
	Mint(context.Context, pgtype.UUID, pgtype.UUID, string) (BindingToken, error)
}

// installationReader re-reads an installation right before an outcome reply.
type installationReader interface {
	GetChannelInstallation(context.Context, db.GetChannelInstallationParams) (db.ChannelInstallation, error)
}

type OutboundReplierConfig struct {
	Binding bindingMinter
	// Installations, when set, fences replies against a revoke or re-install
	// committed after the inbound message was routed.
	Installations                installationReader
	Decrypt                      Decrypter
	AppURL, BindingPath, APIBase string
	HTTPClient                   *http.Client
	Logger                       *slog.Logger
}
type OutboundReplier struct {
	binding                      bindingMinter
	installations                installationReader
	decrypt                      Decrypter
	appURL, bindingPath, apiBase string
	client                       *http.Client
	logger                       *slog.Logger
}

func NewOutboundReplier(cfg OutboundReplierConfig) *OutboundReplier {
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	path := cfg.BindingPath
	if path == "" {
		path = "/zalo/bind"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return &OutboundReplier{binding: cfg.Binding, installations: cfg.Installations, decrypt: cfg.Decrypt, appURL: strings.TrimRight(cfg.AppURL, "/"), bindingPath: path, apiBase: cfg.APIBase, client: cfg.HTTPClient, logger: logger}
}
func (r *OutboundReplier) Reply(ctx context.Context, inst engine.ResolvedInstallation, msg channel.InboundMessage, res engine.Result) {
	var text string
	switch res.Outcome {
	case engine.OutcomeNeedsBinding:
		if msg.Source.ChatType == channel.ChatTypeGroup {
			text = msgGroupUnbound
		} else {
			sender := res.Sender
			if sender == "" {
				sender = msg.Source.SenderID
			}
			if sender == "" || r.binding == nil || r.appURL == "" {
				return
			}
			token, err := r.binding.Mint(ctx, inst.WorkspaceID, inst.ID, sender)
			if err != nil {
				r.logger.WarnContext(ctx, "zalo: mint binding token failed", "error", err)
				return
			}
			text = "Link your Zalo account to Multica: " + r.appURL + r.bindingPath + "?token=" + url.QueryEscape(token.Raw) + "\nThis link expires in 15 minutes. If you do not have a Multica account, ask the agent owner for a guest invitation. The agent owner can view this Zalo conversation in Multica."
		}
	case engine.OutcomeAgentOffline:
		text = msgAgentOffline
	case engine.OutcomeAgentArchived:
		text = msgAgentArchived
	case engine.OutcomeFreshPending:
		text = "Fresh start ready. Your next chat message will run without previous context."
	case engine.OutcomeChatStarted:
		text = "Started a new Multica chat. Your next message will enter it."
	case engine.OutcomeIssueUsage:
		text = "Please include an issue title: /issue <title>"
	case engine.OutcomeIngested:
		if res.IssueID.Valid {
			id := res.IssueIdentifier
			if id == "" {
				id = util.UUIDToString(res.IssueID)
			}
			if res.IssueDuplicate {
				text = "Issue already exists: " + id
			} else {
				text = "Created issue " + id
			}
		}
	case engine.OutcomeDropped:
		if msg.Source.ChatType == channel.ChatTypeP2P || msg.AddressedToBot {
			switch res.DropReason {
			case engine.DropReasonInvocationDenied:
				text = "You do not have permission to use this agent."
			case engine.DropReasonNonWorkspaceMember:
				text = "You are not a member of this Multica workspace."
			}
		}
	}
	if text == "" {
		return
	}
	if err := r.post(ctx, inst, msg, text); err != nil {
		r.logger.WarnContext(ctx, "zalo: outcome reply failed", "error", err)
	}
}
func (r *OutboundReplier) post(ctx context.Context, inst engine.ResolvedInstallation, msg channel.InboundMessage, text string) error {
	row, ok := inst.Platform.(db.ChannelInstallation)
	if !ok {
		return errors.New("zalo installation row unavailable")
	}
	if r.installations != nil {
		current, err := r.installations.GetChannelInstallation(ctx, db.GetChannelInstallationParams{ID: row.ID, ChannelType: string(TypeZalo)})
		if err != nil {
			return fmt.Errorf("recheck installation: %w", err)
		}
		if current.Status != "active" || installCredentialGeneration(current.Config) != installCredentialGeneration(row.Config) {
			return nil
		}
	}
	creds, err := decodeCredentials(row.Config, r.decrypt)
	if err != nil {
		return fmt.Errorf("decode credentials: %w", err)
	}
	_, err = newBotAPI(r.apiBase, creds.BotToken, r.client).SendMessage(ctx, msg.Source.ChatID, text)
	return err
}

var _ engine.OutboundReplier = (*OutboundReplier)(nil)
