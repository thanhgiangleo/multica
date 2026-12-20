package protocol

import "testing"

func TestConnectionRecoveryEligibility(t *testing.T) {
	for _, tc := range []struct {
		provider, status string
		want             bool
	}{
		{"hermes", "online", false}, {"claude", "online", false}, {"codex", "online", false},
		{"hermes", "offline", true}, {"claude", "error", true}, {"codex", "offline", true},
		{"hermes", "unstable", false}, {"hermes", "", false}, {"dsh", "offline", false},
	} {
		if got := CanRecoverConnection(tc.provider, tc.status); got != tc.want {
			t.Errorf("%s/%s = %v, want %v", tc.provider, tc.status, got, tc.want)
		}
	}
}
