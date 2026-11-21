package zalo

import (
	"encoding/json"
	"errors"
	"testing"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

func TestValidateShareLink(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    string
		wantErr bool
	}{
		{name: "numeric bot link", in: "https://zalo.me/1315703618739965442", want: "https://zalo.me/1315703618739965442"},
		{name: "surrounding whitespace is trimmed", in: "  https://zalo.me/1315703618739965442\n", want: "https://zalo.me/1315703618739965442"},
		{name: "host is case-insensitive and canonicalised", in: "https://ZALO.me/abc.DEF_1-2", want: "https://zalo.me/abc.DEF_1-2"},
		{name: "empty clears the link", in: "", want: ""},
		{name: "blank clears the link", in: "   ", want: ""},
		{name: "http is refused", in: "http://zalo.me/123", wantErr: true},
		{name: "other host is refused", in: "https://example.com/123", wantErr: true},
		{name: "suffix host is refused", in: "https://zalo.me.evil.com/123", wantErr: true},
		{name: "prefix host is refused", in: "https://evilzalo.me/123", wantErr: true},
		{name: "subdomain is refused", in: "https://www.zalo.me/123", wantErr: true},
		{name: "userinfo is refused", in: "https://user@zalo.me/123", wantErr: true},
		{name: "userinfo lookalike host is refused", in: "https://zalo.me@evil.com/123", wantErr: true},
		{name: "port is refused", in: "https://zalo.me:8443/123", wantErr: true},
		{name: "query is refused", in: "https://zalo.me/123?text=hi", wantErr: true},
		{name: "fragment is refused", in: "https://zalo.me/123#x", wantErr: true},
		{name: "missing path is refused", in: "https://zalo.me", wantErr: true},
		{name: "root path is refused", in: "https://zalo.me/", wantErr: true},
		{name: "extra path segment is refused", in: "https://zalo.me/123/456", wantErr: true},
		{name: "trailing slash is refused", in: "https://zalo.me/123/", wantErr: true},
		{name: "illegal path character is refused", in: "https://zalo.me/12 3", wantErr: true},
		{name: "javascript scheme is refused", in: "javascript:alert(1)", wantErr: true},
		{name: "scheme-relative is refused", in: "//zalo.me/123", wantErr: true},
		{name: "bare host is refused", in: "zalo.me/123", wantErr: true},
		{name: "overlong value is refused", in: "https://zalo.me/" + string(make([]byte, 300)), wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ValidateShareLink(tc.in)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidShareLink) {
					t.Fatalf("ValidateShareLink(%q) err = %v, want ErrInvalidShareLink", tc.in, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("ValidateShareLink(%q) unexpected error: %v", tc.in, err)
			}
			if got != tc.want {
				t.Fatalf("ValidateShareLink(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// The bot token lives in the same JSON blob as the share link, so merging must
// never drop or rewrite any other key.
func TestMergeShareLinkKeepsEveryOtherKey(t *testing.T) {
	raw := json.RawMessage(`{"app_id":"4134753373959294467","bot_name":"Bot MinManMax","account_name":"bot.LwarBJph","bot_token_encrypted":"c2VjcmV0","generation":"g1"}`)

	merged, err := mergeShareLink(raw, "https://zalo.me/1315703618739965442")
	if err != nil {
		t.Fatalf("mergeShareLink: %v", err)
	}
	var got map[string]string
	if err := json.Unmarshal(merged, &got); err != nil {
		t.Fatalf("merged config is not valid JSON: %v", err)
	}
	want := map[string]string{
		"app_id":              "4134753373959294467",
		"bot_name":            "Bot MinManMax",
		"account_name":        "bot.LwarBJph",
		"bot_token_encrypted": "c2VjcmV0",
		"generation":          "g1",
		"share_link":          "https://zalo.me/1315703618739965442",
	}
	if len(got) != len(want) {
		t.Fatalf("merged keys = %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("merged[%q] = %q, want %q", k, got[k], v)
		}
	}
}

func TestMergeShareLinkEmptyRemovesOnlyTheLink(t *testing.T) {
	raw := json.RawMessage(`{"app_id":"1","bot_token_encrypted":"c2VjcmV0","share_link":"https://zalo.me/9"}`)

	merged, err := mergeShareLink(raw, "")
	if err != nil {
		t.Fatalf("mergeShareLink: %v", err)
	}
	var got map[string]string
	if err := json.Unmarshal(merged, &got); err != nil {
		t.Fatalf("merged config is not valid JSON: %v", err)
	}
	if _, present := got["share_link"]; present {
		t.Fatalf("share_link should be removed, got %v", got)
	}
	if got["app_id"] != "1" || got["bot_token_encrypted"] != "c2VjcmV0" {
		t.Fatalf("other keys must survive, got %v", got)
	}
}

func TestMergeShareLinkRejectsNonObjectConfig(t *testing.T) {
	for _, raw := range []string{``, `null`, `[]`, `"x"`, `{`} {
		if _, err := mergeShareLink(json.RawMessage(raw), "https://zalo.me/1"); err == nil {
			t.Errorf("mergeShareLink(%q) = nil error, want an error so a broken config is never overwritten", raw)
		}
	}
}

func TestDecodePublicConfigExposesShareLink(t *testing.T) {
	raw := json.RawMessage(`{"app_id":"1","bot_name":"B","account_name":"a","bot_token_encrypted":"c2VjcmV0","share_link":"https://zalo.me/9"}`)
	got := DecodePublicConfig(raw)
	if got.ShareLink != "https://zalo.me/9" {
		t.Fatalf("ShareLink = %q, want https://zalo.me/9", got.ShareLink)
	}
	if got := DecodePublicConfig(json.RawMessage(`{"app_id":"1"}`)); got.ShareLink != "" {
		t.Fatalf("ShareLink without the key = %q, want empty", got.ShareLink)
	}
}

// Reinstalling the same bot (token rotation) rewrites the whole config blob, so
// the owner's link must be carried over; a different bot must not inherit it.
func TestShareLinkToCarry(t *testing.T) {
	agentA := parseTestUUID(t, "11111111-1111-1111-1111-111111111111")
	agentB := parseTestUUID(t, "22222222-2222-2222-2222-222222222222")
	installs := []db.ChannelInstallation{
		{AgentID: agentA, Status: "active", Config: []byte(`{"app_id":"bot-1","share_link":"https://zalo.me/111"}`)},
		{AgentID: agentB, Status: "active", Config: []byte(`{"app_id":"bot-2","share_link":"https://zalo.me/222"}`)},
	}
	if got := shareLinkToCarry(installs, agentA, "bot-1"); got != "https://zalo.me/111" {
		t.Errorf("same agent and same bot = %q, want the stored link", got)
	}
	if got := shareLinkToCarry(installs, agentA, "bot-9"); got != "" {
		t.Errorf("same agent but a different bot = %q, want empty", got)
	}
	if got := shareLinkToCarry(installs, agentB, "bot-1"); got != "" {
		t.Errorf("another agent's bot = %q, want empty", got)
	}
	revoked := []db.ChannelInstallation{{AgentID: agentA, Status: "revoked", Config: []byte(`{"app_id":"bot-1","share_link":"https://zalo.me/111"}`)}}
	if got := shareLinkToCarry(revoked, agentA, "bot-1"); got != "https://zalo.me/111" {
		t.Errorf("reinstall after revoke = %q, want the link kept", got)
	}
}
