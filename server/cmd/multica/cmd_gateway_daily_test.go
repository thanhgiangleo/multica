package main

import "testing"

func TestGatewayDailyResponseRejectsUnboundAndUnknownOutcomes(t *testing.T) {
	input := map[string]any{"request_id": "one", "cutoff": "2026-10-27"}
	for _, tc := range []struct {
		value gatewayDailyResult
		valid bool
	}{
		{gatewayDailyResult{RequestID: "one", Cutoff: "2026-10-27", Delivery: "sent", MessageID: 7}, true},
		{gatewayDailyResult{RequestID: "other", Cutoff: "2026-10-27", Delivery: "sent", MessageID: 7}, false},
		{gatewayDailyResult{RequestID: "one", Cutoff: "2026-10-27", Delivery: "sent"}, false},
		{gatewayDailyResult{RequestID: "one", Cutoff: "2026-10-27", Delivery: "blocked", Blocker: "private message"}, false},
		{gatewayDailyResult{RequestID: "one", Cutoff: "2026-10-27", Delivery: "unknown", Blocker: "BLOCKED_DELIVERY_UNKNOWN"}, true},
		{gatewayDailyResult{RequestID: "one", Cutoff: "2026-10-27", Delivery: "unknown", Blocker: "BLOCKED_DELIVERY_UNKNOWN", MessageID: 7}, false},
	} {
		if got := gatewayDailyResponseValid(tc.value, input); got != tc.valid {
			t.Fatalf("response %+v: got %v, want %v", tc.value, got, tc.valid)
		}
	}
}
