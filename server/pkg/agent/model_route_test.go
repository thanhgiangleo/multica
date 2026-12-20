package agent

import (
	"encoding/json"
	"testing"
)

func TestParseACPModelRouteFromMeta(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		meta   string
		want   ModelRoute
		wantOK bool
	}{
		{
			name: "proxy served another deployment",
			meta: `{"hermes":{"route":{"model":"openai/9r/gpt-6.1-sol","requested":"hermes/sonnet-5-5-sol-6-1","fallback":true,"fallbackSource":"litellm","attemptedFallbacks":1,"thinking":"high"}}}`,
			want: ModelRoute{
				Model: "openai/9r/gpt-6.1-sol", Requested: "hermes/sonnet-5-5-sol-6-1", Thinking: "high",
				Fallback: true, FallbackSource: "litellm", AttemptedFallbacks: 1, Source: ModelRouteSourceReported,
			},
			wantOK: true,
		},
		{
			name:   "no fallback",
			meta:   `{"hermes":{"route":{"model":" openai/cc/claude-sonnet-5-5 ","thinking":"max"}}}`,
			want:   ModelRoute{Model: "openai/cc/claude-sonnet-5-5", Thinking: "max", Source: ModelRouteSourceReported},
			wantOK: true,
		},
		{name: "negative fallback count is clamped", meta: `{"hermes":{"route":{"model":"m","attemptedFallbacks":-3}}}`, want: ModelRoute{Model: "m", Source: ModelRouteSourceReported}, wantOK: true},
		{name: "configuration is not observation", meta: `{"hermes":{"route":{"model":"alias","source":"configured"}}}`, want: ModelRoute{Model: "alias", Source: ModelRouteSourceConfigured}, wantOK: true},
		{
			name:   "response evidence survives ACP parsing",
			meta:   `{"hermes":{"route":{"model":"provider/model-b","requested":"alias","responseModel":"provider/model-b","evidence":"response","source":"reported","thinking":"high"}}}`,
			want:   ModelRoute{Model: "provider/model-b", Requested: "alias", ResponseModel: "provider/model-b", Evidence: "response", Source: ModelRouteSourceReported, Thinking: "high"},
			wantOK: true,
		},
		{name: "usage only, no route", meta: `{"usage":{"inputTokens":1}}`},
		{name: "route without a model", meta: `{"hermes":{"route":{"thinking":"high"}}}`},
		{name: "null route", meta: `{"hermes":{"route":null}}`},
		{name: "null meta", meta: `null`},
		{name: "empty meta", meta: ``},
		{name: "malformed meta", meta: `{"hermes":`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, ok := parseACPModelRouteFromMeta(json.RawMessage(tt.meta))
			if ok != tt.wantOK {
				t.Fatalf("ok: got %v, want %v", ok, tt.wantOK)
			}
			if got != tt.want {
				t.Errorf("route: got %+v, want %+v", got, tt.want)
			}
		})
	}
}

// The daemon sees the route on the same usage_update frames that carry the
// token counters, so one frame may carry either or both.
func TestHermesClientReportsModelRouteFromUsageUpdate(t *testing.T) {
	t.Parallel()

	var routes []ModelRoute
	var usages []map[string]TokenUsage
	c := &hermesClient{
		pending:      make(map[int]*pendingRPC),
		usageModel:   "m",
		onModelRoute: func(r ModelRoute) { routes = append(routes, r) },
		onUsage:      func(u map[string]TokenUsage) { usages = append(usages, u) },
	}

	// Route only: no counters, so nothing to meter but the route is reported.
	c.handleLine(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"usage_update","size":1000,"used":10,"_meta":{"hermes":{"route":{"model":"direct/qwen3.8-27b","requested":"hermes/sonnet-5-5-sol-6-1","fallback":true,"fallbackSource":"hermes","thinking":"high"}}}}}}`)
	// Counters only: no route, so the previous one stays the latest report.
	c.handleLine(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"usage_update","_meta":{"usage":{"inputTokens":100,"outputTokens":5}}}}}`)

	if len(routes) != 1 {
		t.Fatalf("route reports: got %d, want 1", len(routes))
	}
	if r := routes[0]; r.Model != "direct/qwen3.8-27b" || !r.Fallback || r.FallbackSource != "hermes" || r.Thinking != "high" || r.Source != ModelRouteSourceReported {
		t.Errorf("route: got %+v", r)
	}
	if len(usages) == 0 || usages[len(usages)-1]["m"].InputTokens != 100 {
		t.Errorf("token counters must still be metered alongside the route: got %+v", usages)
	}
}

// A caller that does not show the route must not pay for parsing it.
func TestHermesClientModelRouteWithoutSink(t *testing.T) {
	t.Parallel()

	c := &hermesClient{pending: make(map[int]*pendingRPC)}
	c.handleLine(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"usage_update","_meta":{"hermes":{"route":{"model":"m"}}}}}}`)
}
