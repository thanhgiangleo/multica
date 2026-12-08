package channel

import "testing"

func TestOwnerVisibleChatSource(t *testing.T) {
	for _, tc := range []struct {
		source string
		want   bool
	}{
		{"telegram", true},
		{"zalo", true},
		{"", false},
		{"slack", false},
		{"feishu", false},
		{"Telegram", false},
	} {
		if got := OwnerVisibleChatSource(tc.source); got != tc.want {
			t.Errorf("OwnerVisibleChatSource(%q) = %v, want %v", tc.source, got, tc.want)
		}
	}
}
