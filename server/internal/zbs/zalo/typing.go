package zalo

import (
	"context"
	"log/slog"
	"net/http"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// typingNotifier shows Zalo's documented "typing" chat action when a message
// is ingested. The provider expires the state on its own, so OnSettled has
// nothing to clear, matching the Telegram notifier.
type typingNotifier struct {
	decrypt Decrypter
	apiBase string
	client  *http.Client
	logger  *slog.Logger
}

// NewTypingNotifier builds the sendChatAction-based typing indicator.
func NewTypingNotifier(decrypt Decrypter, apiBase string, client *http.Client, logger *slog.Logger) engine.TypingNotifier {
	if logger == nil {
		logger = slog.Default()
	}
	return &typingNotifier{decrypt: decrypt, apiBase: apiBase, client: client, logger: logger}
}

func (n *typingNotifier) OnIngested(ctx context.Context, inst engine.ResolvedInstallation, msg channel.InboundMessage, _, _ pgtype.UUID) {
	row, ok := inst.Platform.(db.ChannelInstallation)
	if !ok || msg.Source.ChatID == "" {
		return
	}
	creds, err := decodeCredentials(row.Config, n.decrypt)
	if err != nil {
		n.logger.WarnContext(ctx, "zalo typing: decode credentials failed", "error", err)
		return
	}
	if err := newBotAPI(n.apiBase, creds.BotToken, n.client).SendChatAction(ctx, msg.Source.ChatID); err != nil {
		n.logger.WarnContext(ctx, "zalo typing: sendChatAction failed", "error", err)
	}
}

func (n *typingNotifier) OnSettled(context.Context, pgtype.UUID, engine.TypingSettlement) {}

var _ engine.TypingNotifier = (*typingNotifier)(nil)
