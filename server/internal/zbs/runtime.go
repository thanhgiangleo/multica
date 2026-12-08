package zbs

import (
	"context"
	"log/slog"
	"time"

	"github.com/multica-ai/multica/server/internal/handler"
	"github.com/multica-ai/multica/server/internal/integrations/channel"
)

// zaloInboxRetryDelay paces restarts of the durable inbox worker after a
// storage failure.
const zaloInboxRetryDelay = 2 * time.Second

type zaloInboxRunner interface {
	Run(ctx context.Context, handle channel.InboundHandler) error
}

// StartZalo starts Zalo outbound workers and the durable inbox worker. The
// caller owns ctx and the position of this call in the server lifecycle.
// Inbox replay needs both the inbox and the channel router.
func StartZalo(ctx context.Context, h *handler.Handler) {
	if h.ZaloOutbound != nil {
		h.ZaloOutbound.Start(ctx)
	}
	if h.ZaloInbox != nil && h.ChannelRouter != nil {
		go runZaloInbox(ctx, h.ZaloInbox, h.ChannelRouter.Handle, zaloInboxRetryDelay)
	}
}

// JoinZalo waits up to timeout for Zalo outbound workers to exit.
func JoinZalo(h *handler.Handler, timeout time.Duration) {
	if h.ZaloOutbound != nil && !h.ZaloOutbound.WaitWithTimeout(timeout) {
		slog.Warn("zalo outbound workers did not exit within shutdown timeout")
	}
}

// runZaloInbox restarts the inbox worker until ctx ends; a stopped worker is
// retried after retryDelay.
func runZaloInbox(ctx context.Context, inbox zaloInboxRunner, handle channel.InboundHandler, retryDelay time.Duration) {
	for ctx.Err() == nil {
		if err := inbox.Run(ctx, handle); err != nil && ctx.Err() == nil {
			slog.Warn("zalo: inbound inbox worker stopped; retrying", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryDelay):
		}
	}
}
