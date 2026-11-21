package zbs

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/integrations/telegram"
	"github.com/multica-ai/multica/server/internal/util/secretbox"
	"github.com/multica-ai/multica/server/internal/zbs/telegramalerts"
)

// ConfigureTelegramIssueAlerts leaves notification rules disabled by default;
// enabling a rule is a separate, owner-authorized operator action.
func ConfigureTelegramIssueAlerts(h *handler.Handler, pool *pgxpool.Pool, appURL string) {
	key, err := secretbox.LoadKey("MULTICA_TELEGRAM_SECRET_KEY")
	if err != nil {
		return
	}
	box, err := secretbox.New(key)
	if err != nil {
		return
	}
	sender := telegram.NewIssueAlertSender(box.Open)
	h.TelegramDailySender = sender
	worker, err := telegramalerts.New(pool, sender, appURL, slog.Default())
	if err != nil {
		slog.Warn("telegram issue alerts disabled: require HTTPS app URL")
		return
	}
	h.TelegramIssueAlerts = worker
}
