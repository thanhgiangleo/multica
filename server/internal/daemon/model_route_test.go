package daemon

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/multica-ai/multica/server/pkg/agent"
)

func TestModelRouteFlushPreservesLatestShortTurn(t *testing.T) {
	var mu sync.Mutex
	var seen []agent.ModelRoute
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var route agent.ModelRoute
		if err := json.NewDecoder(r.Body).Decode(&route); err != nil {
			t.Error(err)
		}
		mu.Lock()
		seen = append(seen, route)
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	d := &Daemon{client: NewClient(srv.URL)}
	initial := agent.ModelRoute{Model: "configured", Source: "configured"}
	observe, stop := d.startModelRouteFlush(context.Background(), "task", initial, slog.New(slog.NewTextHandler(io.Discard, nil)))
	latest := agent.ModelRoute{Model: "actual", Thinking: "high", Source: "reported"}
	observe(latest)
	stop()
	stop()
	mu.Lock()
	defer mu.Unlock()
	if len(seen) == 0 || seen[len(seen)-1] != latest {
		t.Fatalf("latest route was lost at shutdown: %+v", seen)
	}
}
