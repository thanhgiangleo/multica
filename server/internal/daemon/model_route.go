package daemon

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/multica-ai/multica/server/pkg/agent"
)

// The protocol reader never waits for HTTP. Coalesce observations and flush the
// last one before task completion so short turns retain their final label.
func (d *Daemon) startModelRouteFlush(ctx context.Context, taskID string, initial agent.ModelRoute, log *slog.Logger) (func(agent.ModelRoute), func()) {
	var mu sync.Mutex
	latest := initial
	wake := make(chan struct{}, 1)
	done, stopped := make(chan struct{}), make(chan struct{})
	observe := func(r agent.ModelRoute) {
		mu.Lock()
		latest = r
		mu.Unlock()
		select {
		case wake <- struct{}{}:
		default:
		}
	}
	go func() {
		defer close(stopped)
		var sent agent.ModelRoute
		flush := func() {
			mu.Lock()
			r := latest
			mu.Unlock()
			if r.Model == "" || r == sent {
				return
			}
			reqCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			err := d.client.postJSON(reqCtx, fmt.Sprintf("/api/daemon/tasks/%s/model-route", taskID), r, nil)
			if err != nil {
				log.Debug("model route report failed", "error", err)
				return
			}
			sent = r
		}
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		flush()
		for {
			select {
			case <-wake:
				flush()
			case <-ticker.C:
				flush()
			case <-done:
				flush()
				return
			case <-ctx.Done():
				flush()
				return
			}
		}
	}()
	return observe, sync.OnceFunc(func() { close(done); <-stopped })
}
