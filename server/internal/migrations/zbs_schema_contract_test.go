package migrations

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// TestZBSSchemaContract pins what the fork needs from the migrated schema. It
// fails when an upstream migration redefines a CHECK the fork widened, takes a
// fork name, or when a fork migration is missing.
func TestZBSSchemaContract(t *testing.T) {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("integration test requires Postgres at DATABASE_URL")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pool.Close()

	for _, table := range []string{
		"zbs_telegram_guest_invite", "zbs_telegram_guest_grant", "zbs_telegram_guest_attempt",
		"zbs_zalo_guest_invite", "zbs_zalo_guest_grant", "zbs_zalo_guest_attempt", "zbs_zalo_update_inbox",
	} {
		var exists bool
		if err := pool.QueryRow(ctx, `SELECT to_regclass('public.' || $1) IS NOT NULL`, table).Scan(&exists); err != nil || !exists {
			t.Errorf("table %s missing (err=%v)", table, err)
		}
	}

	for _, c := range []struct{ table, column, dataType string }{
		{"user", "zbs_is_shadow", "boolean"},
		{"chat_session", "zbs_source_channel_type", "text"},
		{"chat_session", "zbs_source_channel_chat_type", "text"},
		{"chat_session", "zbs_has_guest_history", "boolean"},
		{"chat_message", "zbs_sender_user_id", "uuid"},
		{"chat_message", "zbs_sender_external_id", "text"},
		{"chat_message", "zbs_sender_display_name", "text"},
		{"channel_task_delivery", "zbs_guest_shadow_user_id", "uuid"},
		{"channel_task_delivery", "zbs_guest_grant_generation", "bigint"},
		{"channel_chat_context_generation", "zbs_guest_shadow_user_id", "uuid"},
		{"channel_chat_context_generation", "zbs_guest_grant_generation", "bigint"},
	} {
		var got string
		err := pool.QueryRow(ctx, `
			SELECT data_type FROM information_schema.columns
			WHERE table_schema = 'public' AND table_name = $1 AND column_name = $2`, c.table, c.column).Scan(&got)
		if err != nil || got != c.dataType {
			t.Errorf("%s.%s: type %q (err=%v), want %s", c.table, c.column, got, err, c.dataType)
		}
	}

	for _, c := range []struct{ table, constraint, value string }{
		{"issue", "issue_origin_type_check", "'zalo_chat'"},
		{"attachment", "attachment_uploader_type_check", "'guest'"},
	} {
		var definition string
		err := pool.QueryRow(ctx, `
			SELECT pg_get_constraintdef(oid) FROM pg_constraint
			WHERE conrelid = ('public.' || $1)::regclass AND conname = $2`, c.table, c.constraint).Scan(&definition)
		if err != nil || !strings.Contains(definition, c.value) {
			t.Errorf("%s no longer allows %s: %q (err=%v); add a zbs migration that recreates it with upstream values plus %s",
				c.constraint, c.value, definition, err, c.value)
		}
	}

	var invalid []string
	rows, err := pool.Query(ctx, `
		SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
		WHERE c.relname LIKE 'zbs\_%' AND NOT i.indisvalid`)
	if err != nil {
		t.Fatalf("list invalid indexes: %v", err)
	}
	for rows.Next() {
		var name string
		_ = rows.Scan(&name)
		invalid = append(invalid, name)
	}
	rows.Close()
	if len(invalid) > 0 {
		t.Errorf("invalid zbs indexes: %v", invalid)
	}

	files, err := filepath.Glob(filepath.Join(realZBSMigrationsDir(t), "*.up.sql"))
	if err != nil || len(files) == 0 {
		t.Fatalf("list zbs migrations: %v", err)
	}
	for _, file := range files {
		version := ExtractVersion(file)
		var applied bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations_zbs WHERE version = $1)`, version).Scan(&applied); err != nil || !applied {
			t.Errorf("zbs migration %s not recorded in schema_migrations_zbs (err=%v)", version, err)
		}
	}
}
