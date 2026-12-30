package main

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/multica-ai/multica/server/internal/migrations"
)

// zbs: fork migrations (server/migrations_zbs) are tracked in their own table
// and always run after upstream on up, before upstream on down.

const zbsSchemaMigrationsTable = "schema_migrations_zbs"

// zbsConcurrentIndexCleanups mirrors concurrentIndexCleanups for the fork set:
// every fork migration that builds an index concurrently maps to that index.
var zbsConcurrentIndexCleanups = map[string]string{
	"002_telegram_chat_owner_visibility_index":  "zbs_idx_chat_session_telegram_agent",
	"003_zalo_chat_owner_visibility_index":      "zbs_idx_chat_session_zalo_agent",
	"004_channel_reply_delivery_task_index":     "zbs_idx_channel_reply_delivery_task",
	"008_zalo_update_inbox_message_index":       "zbs_idx_zalo_update_inbox_message",
	"009_zalo_update_inbox_claim_index":         "zbs_idx_zalo_update_inbox_claim",
	"010_zalo_update_inbox_chat_index":          "zbs_idx_zalo_update_inbox_chat",
	"011_zalo_update_inbox_id_index":            "zbs_idx_zalo_update_inbox_id",
	"013_telegram_guest_invite_id_index":        "zbs_telegram_guest_invite_id_uidx",
	"014_telegram_guest_grant_identity_index":   "zbs_telegram_guest_grant_identity_uidx",
	"016_telegram_guest_invite_code_index":      "zbs_telegram_guest_invite_code_uidx",
	"017_telegram_guest_grant_user_index":       "zbs_telegram_guest_grant_user_uidx",
	"018_telegram_guest_grant_invite_index":     "zbs_telegram_guest_grant_invite_idx",
	"022_telegram_guest_attempt_index":          "zbs_telegram_guest_attempt_key_uidx",
	"026_zalo_guest_invite_id_index":            "zbs_zalo_guest_invite_id_uidx",
	"027_zalo_guest_grant_identity_index":       "zbs_zalo_guest_grant_identity_uidx",
	"029_zalo_guest_invite_code_index":          "zbs_zalo_guest_invite_code_uidx",
	"030_zalo_guest_grant_user_index":           "zbs_zalo_guest_grant_user_uidx",
	"031_zalo_guest_grant_invite_index":         "zbs_zalo_guest_grant_invite_idx",
	"033_zalo_guest_attempt_index":              "zbs_zalo_guest_attempt_key_uidx",
	"038_telegram_issue_alert_rule_index":       "zbs_telegram_issue_alert_rule_id_idx",
	"039_telegram_issue_alert_delivery_index":   "zbs_telegram_issue_alert_delivery_key_idx",
	"040_telegram_issue_alert_pending_index":    "zbs_telegram_issue_alert_pending_idx",
	"041_telegram_issue_alert_activity_index":   "zbs_telegram_issue_alert_activity_idx",
	"043_gateway_daily_telegram_rule_index":     "zbs_gateway_daily_telegram_rule_workspace_idx",
	"044_gateway_daily_telegram_delivery_index": "zbs_gateway_daily_telegram_delivery_request_idx",
	"048_workflow_version_idx":                  "zbs_workflow_version_idx",
	"049_task_model_task_idx":                   "zbs_task_model_task_idx",
	"050_task_model_issue_idx":                  "zbs_task_model_issue_idx",
}

func zbsHooksForDirection(direction string) map[string]preMigrationHook {
	if direction != "up" {
		return nil
	}
	hooks := make(map[string]preMigrationHook, len(zbsConcurrentIndexCleanups))
	for version, index := range zbsConcurrentIndexCleanups {
		hooks[version] = cleanupInvalidConcurrentIndexHook(index)
	}
	return hooks
}

func zbsRunOptions(direction string) (runOptions, error) {
	files, err := migrations.ZBSFiles(direction)
	if err != nil {
		return runOptions{}, fmt.Errorf("find zbs migration files: %w", err)
	}
	return runOptions{
		Direction:             direction,
		Files:                 files,
		SchemaMigrationsTable: zbsSchemaMigrationsTable,
		Hooks:                 zbsHooksForDirection(direction),
	}, nil
}

// runAllMigrations applies upstream then the fork on up, and the fork then
// upstream on down. Each set takes the same advisory lock in turn.
func runAllMigrations(ctx context.Context, pool *pgxpool.Pool, upstream, zbs runOptions) error {
	if err := refuseUnconvertedForkSchema(ctx, pool, upstream, zbs); err != nil {
		return err
	}
	first, second := upstream, zbs
	if upstream.Direction == "down" {
		first, second = zbs, upstream
	}
	if err := runMigrations(ctx, pool, first); err != nil {
		return err
	}
	return runMigrations(ctx, pool, second)
}

// zbsLegacyBaseVersion is the last upstream migration before the fork's
// migrations moved out of server/migrations: fork migration NNN used to be
// upstream number zbsLegacyBaseVersion+NNN with the same suffix.
const zbsLegacyBaseVersion = 563

// refuseUnconvertedForkSchema stops a run on a database that still records the
// fork migrations under their old upstream numbers. Applying the zbs set there
// would create a second, empty copy of every fork table beside the real data
// and block the conversion script afterwards.
func refuseUnconvertedForkSchema(ctx context.Context, pool *pgxpool.Pool, upstream, zbs runOptions) error {
	legacy := make([]string, 0, len(zbs.Files))
	for _, file := range zbs.Files {
		number, suffix, ok := strings.Cut(migrations.ExtractVersion(filepath.Base(file)), "_")
		n, err := strconv.Atoi(number)
		if !ok || err != nil {
			continue
		}
		legacy = append(legacy, fmt.Sprintf("%d_%s", zbsLegacyBaseVersion+n, suffix))
	}
	if len(legacy) == 0 {
		return nil
	}
	table := upstream.SchemaMigrationsTable
	if table == "" {
		table = defaultSchemaMigrationsTable
	}
	var exists bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", table).Scan(&exists); err != nil {
		return fmt.Errorf("check %s: %w", table, err)
	}
	if !exists {
		return nil
	}
	tableIdent, err := quoteQualifiedIdentifier(table)
	if err != nil {
		return err
	}
	var found int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM "+tableIdent+" WHERE version = ANY($1)", legacy).Scan(&found); err != nil {
		return fmt.Errorf("check legacy fork migrations: %w", err)
	}
	if found > 0 {
		return fmt.Errorf("%s records %d fork migrations under their pre-zbs numbers; stop the API, back up the database, and run scripts/zbs/convert-legacy-fork-schema.sql before migrating", table, found)
	}
	return nil
}
