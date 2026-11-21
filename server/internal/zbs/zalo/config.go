// Package zalo adapts the Zalo Bot API to the shared channel engine.
package zalo

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/multica-ai/multica/server/internal/integrations/channel"
)

// TypeZalo is the channel discriminator for the Zalo adapter. Defined
// here (not in the channel core) so registering the platform never edits the
// core, mirroring TypeSlack.
const TypeZalo channel.Type = "zalo"

// installConfig is the JSON shape stored in channel_installation.config for a
// Zalo installation.
//
// app_id holds the bot id returned by getMe. It fills the generic (channel_type, config->>'app_id')
// routing slot; inbound needs no per-event routing lookup (each polling loop
// serves exactly one installation), but the unique index still guarantees one
// bot maps to one agent across all workspaces.
//
// bot_token_encrypted is base64-encoded secretbox ciphertext, never plaintext,
// mirroring Slack's bot_token_encrypted and Feishu's app_secret_encrypted.
type installConfig struct {
	AppID             string `json:"app_id"`
	BotName           string `json:"bot_name,omitempty"`
	AccountName       string `json:"account_name,omitempty"`
	BotTokenEncrypted string `json:"bot_token_encrypted"`
	Generation        string `json:"generation,omitempty"`
	// ShareLink is the owner-supplied https://zalo.me/<id> chat link shown to
	// guests; Zalo gives no way to derive it from the bot token.
	ShareLink string `json:"share_link,omitempty"`
}

// credentials is the decoded, decrypted form the transports run on. The
// installation identity (workspace / agent / installer) is deliberately
// absent: it is resolved per message by the Router, as in Feishu and Slack.
type credentials struct {
	BotID       string
	BotName     string
	AccountName string
	BotToken    string
}

// Decrypter turns stored ciphertext into plaintext. The wiring injects a
// secretbox-backed implementation; tests inject nil (stored bytes are treated
// as plaintext).
type Decrypter func(ciphertext []byte) (plaintext []byte, err error)

// decodeCredentials parses the per-installation config blob and decrypts the
// stored bot token. It is the single place the Zalo config JSON is
// interpreted.
func decodeCredentials(raw json.RawMessage, decrypt Decrypter) (credentials, error) {
	if len(raw) == 0 {
		return credentials{}, errors.New("zalo: empty installation config")
	}
	var cfg installConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return credentials{}, fmt.Errorf("decode zalo installation config: %w", err)
	}
	token, err := decryptToken(cfg.BotTokenEncrypted, decrypt)
	if err != nil {
		return credentials{}, fmt.Errorf("decrypt bot token: %w", err)
	}
	return credentials{
		BotID:   cfg.AppID,
		BotName: cfg.BotName, AccountName: cfg.AccountName,
		BotToken: token,
	}, nil
}

// PublicConfig is the non-secret subset of an installation config, safe to
// surface on the management API (the encrypted bot token is never included).
type PublicConfig struct {
	BotID       string
	BotName     string
	AccountName string
	ShareLink   string
}

// DecodePublicConfig extracts the display-safe fields from a stored config
// blob. A decode miss yields a zero PublicConfig rather than an error so the
// management list still renders the row.
func DecodePublicConfig(raw json.RawMessage) PublicConfig {
	var cfg installConfig
	_ = json.Unmarshal(raw, &cfg)
	return PublicConfig{BotID: cfg.AppID, BotName: cfg.BotName, AccountName: cfg.AccountName, ShareLink: cfg.ShareLink}
}

// decryptToken base64-decodes the stored ciphertext (tolerating MIME newline
// wrapping) and runs it through the injected Decrypter; mirrors the Slack
// helper of the same name.
func decryptToken(enc string, decrypt Decrypter) (string, error) {
	if enc == "" {
		return "", nil
	}
	ciphertext, err := base64.StdEncoding.DecodeString(stripWhitespace(enc))
	if err != nil {
		return "", fmt.Errorf("base64 decode: %w", err)
	}
	if decrypt == nil {
		return string(ciphertext), nil
	}
	plaintext, err := decrypt(ciphertext)
	if err != nil {
		return "", err
	}
	return string(plaintext), nil
}

func stripWhitespace(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch r {
		case ' ', '\t', '\n', '\r':
			continue
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// validateBotToken rejects path separators and whitespace before the token is used in an API path.
func validateBotToken(token string) error {
	if token == "" || strings.ContainsAny(token, "/\\?#") || strings.IndexFunc(token, func(r rune) bool { return r <= ' ' || r == 127 }) >= 0 {
		return ErrInvalidBotToken
	}
	return nil
}
