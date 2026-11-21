package zalo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	db "github.com/multica-ai/multica/server/pkg/db/generated"
)

// ErrInvalidShareLink reports a share link that is not a plain
// https://zalo.me/<id> bot link.
var ErrInvalidShareLink = errors.New("zalo: share link must look like https://zalo.me/<bot id>")

const (
	maxShareLinkLength = 200
	shareLinkHost      = "zalo.me"
)

// shareLinkPath is one path segment: the bot's numeric id or a short name.
var shareLinkPath = regexp.MustCompile(`^/[A-Za-z0-9._-]{1,128}$`)

// ValidateShareLink returns the canonical form of a bot chat link, or "" for a
// blank value (which clears the stored link). Only https://zalo.me/<segment> is
// accepted: the link is handed to guests, so no other host, scheme, user info,
// port, query or fragment may reach them.
func ValidateShareLink(raw string) (string, error) {
	link := strings.TrimSpace(raw)
	if link == "" {
		return "", nil
	}
	if len(link) > maxShareLinkLength || strings.ContainsAny(link, "?#") {
		return "", ErrInvalidShareLink
	}
	u, err := url.Parse(link)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Port() != "" || u.Opaque != "" {
		return "", ErrInvalidShareLink
	}
	if !strings.EqualFold(u.Hostname(), shareLinkHost) || !shareLinkPath.MatchString(u.Path) {
		return "", ErrInvalidShareLink
	}
	return "https://" + shareLinkHost + u.Path, nil
}

// mergeShareLink sets (or, for an empty link, removes) share_link inside an
// installation config blob and leaves every other key untouched: the same blob
// holds the encrypted bot token, so it must never be rebuilt from a subset.
func mergeShareLink(raw json.RawMessage, link string) (json.RawMessage, error) {
	var cfg map[string]json.RawMessage
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("zalo: installation config is not a JSON object: %w", err)
	}
	if cfg == nil {
		return nil, errors.New("zalo: installation config is empty")
	}
	if link == "" {
		delete(cfg, "share_link")
	} else {
		encoded, err := json.Marshal(link)
		if err != nil {
			return nil, fmt.Errorf("zalo: encode share link: %w", err)
		}
		cfg["share_link"] = encoded
	}
	merged, err := json.Marshal(cfg)
	if err != nil {
		return nil, fmt.Errorf("zalo: encode installation config: %w", err)
	}
	return merged, nil
}

// shareLinkToCarry returns the link a reinstall of the same bot on the same
// agent must keep, since a reinstall (credential rotation) rewrites the whole
// config. A different bot never inherits another bot's link.
func shareLinkToCarry(installs []db.ChannelInstallation, agentID pgtype.UUID, appID string) string {
	for _, inst := range installs {
		if inst.AgentID != agentID {
			continue
		}
		if cfg := DecodePublicConfig(inst.Config); cfg.BotID == appID {
			return cfg.ShareLink
		}
	}
	return ""
}

// SetShareLink stores the bot's chat link on an active installation. The row is
// locked and merged in one transaction so a concurrent credential rotation can
// neither be overwritten nor overwrite the link.
func (s *InstallService) SetShareLink(ctx context.Context, id, wsID pgtype.UUID, rawLink string) (db.ChannelInstallation, error) {
	link, err := ValidateShareLink(rawLink)
	if err != nil {
		return db.ChannelInstallation{}, err
	}
	tx, err := s.tx.Begin(ctx)
	if err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("begin zalo share link tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var current []byte
	err = tx.QueryRow(ctx, `SELECT config FROM channel_installation
		WHERE id = $1 AND workspace_id = $2 AND channel_type = $3 AND status = 'active' FOR UPDATE`,
		id, wsID, string(TypeZalo)).Scan(&current)
	if errors.Is(err, pgx.ErrNoRows) {
		return db.ChannelInstallation{}, ErrInstallationNotFound
	}
	if err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("read zalo installation config: %w", err)
	}
	merged, err := mergeShareLink(current, link)
	if err != nil {
		return db.ChannelInstallation{}, err
	}
	if _, err := tx.Exec(ctx, `UPDATE channel_installation SET config = $2, updated_at = now() WHERE id = $1`, id, []byte(merged)); err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("save zalo share link: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return db.ChannelInstallation{}, fmt.Errorf("commit zalo share link: %w", err)
	}
	return s.GetInWorkspace(ctx, id, wsID)
}
