package zalo

import (
	"strings"
	"testing"
)

func TestGuestPairCommandDoesNotLeakCodesToChat(t *testing.T) {
	code := strings.Repeat("A", 43)
	for _, tc := range []struct {
		text     string
		wantCode string
		consumed bool
	}{
		{"/pair " + code, code, true},
		{"/start " + code, code, true},
		{"/pair too-short", "", true},
		{"/start too-short", "", true},
		{"/start", "", false},
		{"hello", "", false},
	} {
		got, consumed := GuestPairCommand(tc.text)
		if got != tc.wantCode || consumed != tc.consumed {
			t.Errorf("pair command %q: code=%q consumed=%v", tc.text, got, consumed)
		}
	}
}
