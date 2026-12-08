package migrations

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const weixinOriginMigrationTestSchema = "weixin_origin_migration_test"

func TestWeixinOriginMigrationsUpDownAndCatalog(t *testing.T) {
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		t.Skip("integration test requires Postgres at DATABASE_URL")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dbURL)
	if err != nil {
		t.Fatalf("connect to Postgres: %v", err)
	}
	defer pool.Close()

	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("acquire Postgres connection: %v", err)
	}
	defer conn.Release()

	cleanup := func() {
		_, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+weixinOriginMigrationTestSchema+" CASCADE")
	}
	cleanup()
	t.Cleanup(cleanup)
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+weixinOriginMigrationTestSchema); err != nil {
		t.Fatalf("create isolated migration schema: %v", err)
	}
	if _, err := conn.Exec(ctx, `SELECT set_config('search_path', $1, false)`, weixinOriginMigrationTestSchema); err != nil {
		t.Fatalf("set isolated migration search path: %v", err)
	}

	if _, err := conn.Exec(ctx, `
		CREATE TABLE issue (
			id UUID PRIMARY KEY,
			origin_type TEXT NULL
		);
		ALTER TABLE issue ADD CONSTRAINT issue_origin_type_check
			CHECK (origin_type IN ('autopilot', 'quick_create', 'lark_chat', 'slack_chat', 'agent_create', 'dingtalk_chat', 'wecom_chat', 'telegram_chat', 'external_chat'));
	`); err != nil {
		t.Fatalf("create pre-channel issue table: %v", err)
	}
	// Production already carries issues created through the generic external chat
	// origin; widening for WeChat/Zalo must neither reject nor drop them.
	if _, err := conn.Exec(ctx, `INSERT INTO issue (id, origin_type) VALUES ($1, 'external_chat')`, "00000000-0000-4000-8000-000000000030"); err != nil {
		t.Fatalf("insert external_chat before widening: %v", err)
	}

	assertWeixinOriginRejected(t, ctx, conn.Conn(), "00000000-0000-4000-8000-000000000001")
	assertZaloOriginRejectedAfterWeixin(t, ctx, conn.Conn(), "00000000-0000-4000-8000-000000000002")

	// The runner applies upstream migrations before the fork migrations.
	applyMigrationFile(t, ctx, conn.Conn(), "667_issue_origin_weixin_chat.up.sql")
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), false, true)
	assertZaloOriginAllowed(t, ctx, conn.Conn(), "00000000-0000-4000-8000-000000000010")
	if _, err := conn.Exec(ctx, `INSERT INTO issue (id, origin_type) VALUES ($1, 'weixin_chat')`, "00000000-0000-4000-8000-000000000011"); err != nil {
		t.Fatalf("insert weixin_chat after upstream widening: %v", err)
	}
	applyMigrationFile(t, ctx, conn.Conn(), "668_issue_origin_weixin_chat_validate.up.sql")
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), true, true)

	applyZBSMigrationFile(t, ctx, conn.Conn(), "005_issue_origin_zalo_chat.up.sql")
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), false, true)
	applyZBSMigrationFile(t, ctx, conn.Conn(), "006_issue_origin_zalo_chat_validate.up.sql")
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), true, true)
	if _, err := conn.Exec(ctx, `INSERT INTO issue (id, origin_type) VALUES ($1, 'zalo_chat')`, "00000000-0000-4000-8000-000000000012"); err != nil {
		t.Fatalf("insert zalo_chat after ZBS widening: %v", err)
	}
	if _, err := conn.Exec(ctx, `INSERT INTO issue (id, origin_type) VALUES ($1, 'external_chat')`, "00000000-0000-4000-8000-000000000031"); err != nil {
		t.Fatalf("insert external_chat after ZBS widening: %v", err)
	}

	// Roll back ZBS before upstream, matching runAllMigrations(down).
	applyZBSMigrationFile(t, ctx, conn.Conn(), "006_issue_origin_zalo_chat_validate.down.sql")
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), false, true)
	if _, err := conn.Exec(ctx, readZBSMigrationFile(t, "005_issue_origin_zalo_chat.down.sql")); err == nil || !strings.Contains(err.Error(), "Zalo issues remain") {
		t.Fatalf("ZBS rollback with Zalo rows: got %v, want refusal", err)
	}
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), false, true)
	if _, err := conn.Exec(ctx, `DELETE FROM issue WHERE origin_type = 'zalo_chat'`); err != nil {
		t.Fatalf("remove Zalo rows before ZBS rollback: %v", err)
	}
	applyZBSMigrationFile(t, ctx, conn.Conn(), "005_issue_origin_zalo_chat.down.sql")
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), true, true)
	assertZaloOriginRejectedAfterWeixin(t, ctx, conn.Conn(), "00000000-0000-4000-8000-000000000013")

	applyMigrationFile(t, ctx, conn.Conn(), "668_issue_origin_weixin_chat_validate.down.sql")
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), false, true)
	assertZaloOriginAllowed(t, ctx, conn.Conn(), "00000000-0000-4000-8000-000000000014")
	if _, err := conn.Exec(ctx, readMigrationFile(t, "667_issue_origin_weixin_chat.down.sql")); err == nil || !strings.Contains(err.Error(), "WeChat or Zalo issues remain") {
		t.Fatalf("upstream rollback with WeChat rows: got %v, want refusal", err)
	}
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), false, true)
	if _, err := conn.Exec(ctx, `DELETE FROM issue WHERE origin_type IN ('weixin_chat', 'zalo_chat')`); err != nil {
		t.Fatalf("remove channel rows before upstream rollback: %v", err)
	}
	applyMigrationFile(t, ctx, conn.Conn(), "667_issue_origin_weixin_chat.down.sql")
	assertWeixinOriginConstraint(t, ctx, conn.Conn(), true, false)
	assertZaloOriginRejectedAfterWeixin(t, ctx, conn.Conn(), "00000000-0000-4000-8000-000000000020")
	assertWeixinOriginRejected(t, ctx, conn.Conn(), "00000000-0000-4000-8000-000000000021")
	var external int
	if err := conn.QueryRow(ctx, `SELECT count(*) FROM issue WHERE origin_type = 'external_chat'`).Scan(&external); err != nil || external != 2 {
		t.Fatalf("external_chat rows after full rollback = %d (err %v), want 2 untouched", external, err)
	}
}

func assertWeixinOriginConstraint(t *testing.T, ctx context.Context, conn *pgx.Conn, wantValidated, wantWeixin bool) {
	t.Helper()
	var validated bool
	var definition string
	if err := conn.QueryRow(ctx, `
		SELECT convalidated, pg_get_constraintdef(oid)
		FROM pg_constraint
		WHERE conrelid = 'issue'::regclass AND conname = 'issue_origin_type_check'
	`).Scan(&validated, &definition); err != nil {
		t.Fatalf("inspect issue origin constraint: %v", err)
	}
	if validated != wantValidated {
		t.Fatalf("constraint validated = %t, want %t", validated, wantValidated)
	}
	if strings.Contains(definition, "weixin_chat") != wantWeixin {
		t.Fatalf("constraint Weixin membership = %t, want %t: %s", strings.Contains(definition, "weixin_chat"), wantWeixin, definition)
	}
}

func assertWeixinOriginRejected(t *testing.T, ctx context.Context, conn *pgx.Conn, id string) {
	t.Helper()
	if _, err := conn.Exec(ctx, `INSERT INTO issue (id, origin_type) VALUES ($1, 'weixin_chat')`, id); !isCheckViolation(err) {
		t.Fatalf("insert weixin_chat under pre-Weixin constraint: got %v, want check violation", err)
	}
}

func assertZaloOriginAllowed(t *testing.T, ctx context.Context, conn *pgx.Conn, id string) {
	t.Helper()
	if _, err := conn.Exec(ctx, `INSERT INTO issue (id, origin_type) VALUES ($1, 'zalo_chat')`, id); err != nil {
		t.Fatalf("insert zalo_chat while preserving the ZBS constraint: %v", err)
	}
}
func assertZaloOriginRejectedAfterWeixin(t *testing.T, ctx context.Context, conn *pgx.Conn, id string) {
	t.Helper()
	if _, err := conn.Exec(ctx, `INSERT INTO issue (id, origin_type) VALUES ($1, 'zalo_chat')`, id); !isCheckViolation(err) {
		t.Fatalf("insert zalo_chat under pre-Zalo constraint: got %v, want check violation", err)
	}
}
