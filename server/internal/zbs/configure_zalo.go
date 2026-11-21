package zbs

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/multica-ai/multica/server/internal/events"
	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/integrations/channel"
	"github.com/multica-ai/multica/server/internal/integrations/channel/engine"
	"github.com/multica-ai/multica/server/internal/storage"
	"github.com/multica-ai/multica/server/internal/util/secretbox"
	"github.com/multica-ai/multica/server/internal/zbs/zalo"
	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// ConfigureZalo wires the fork channel, outbound delivery and durable inbox.
// Its routes remain mounted even if the at-rest key is missing.
func ConfigureZalo(h *handler.Handler, queries *db.Queries, pool *pgxpool.Pool, bus *events.Bus, channelRegistry *channel.Registry, channelRouter *engine.Router, store storage.Storage, appURL string) {
	if zaloKey, err := secretbox.LoadKey("MULTICA_ZALO_SECRET_KEY"); err == nil {
		box, err := secretbox.New(zaloKey)
		if err != nil {
			slog.Error("zalo: secretbox.New failed; integration disabled", "error", err)
		} else {
			bindingSvc := zalo.NewBindingTokenService(queries, pool)
			h.ZaloGuests = zalo.NewGuestService(queries, pool)
			h.ZaloBindingTokens = bindingSvc
			replier := zalo.NewOutboundReplier(zalo.OutboundReplierConfig{
				Binding:       bindingSvc,
				Installations: queries,
				Decrypt:       box.Open,
				AppURL:        appURL,
				Logger:        slog.Default(),
			})
			zaloTyping := zalo.NewTypingNotifier(box.Open, "", nil, slog.Default())
			var zaloMedia engine.MediaResolver
			if store != nil {
				zaloMedia = zalo.NewMediaResolver(store, engine.NewDBMediaIntentLedger(queries), slog.Default(), h.ZaloGuests)
			}
			channelRouter.Register(zalo.TypeZalo, zalo.NewZaloResolverSet(queries, pool, replier, zaloTyping, zaloMedia, h.ZaloGuests))
			outbound := zalo.NewOutbound(queries, box.Open, "", nil, slog.Default(), h.ZaloGuests)
			outbound.Register(bus)
			h.ZaloOutbound = outbound
			zaloInbox := zalo.NewInbox(pool)
			h.ZaloInbox = zaloInbox
			zalo.RegisterZalo(channelRegistry, zalo.ChannelDeps{
				Decrypt:           box.Open,
				Logger:            slog.Default(),
				Queries:           queries,
				Guest:             h.ZaloGuests,
				Media:             zaloMedia,
				Inbox:             zaloInbox,
				RecentContextSize: zalo.DefaultRecentContextSize,
			})
			installSvc, ierr := zalo.NewInstallService(queries, pool, box, slog.Default())
			if ierr != nil {
				slog.Error("zalo: InstallService init failed; install disabled", "error", ierr)
			} else {
				h.ZaloInstall = installSvc
			}
			slog.Info("zalo integration enabled (per-installation long polling)")
		}
	} else {
		slog.Info("zalo integration disabled (MULTICA_ZALO_SECRET_KEY not set)")
	}
}
