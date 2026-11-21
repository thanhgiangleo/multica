package migrations

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const zaloOriginMigrationTestSchema = "zalo_origin_migration_test"

func TestZaloOriginMigrationsUpDownAndCatalog(t *testing.T) {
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
		_, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+zaloOriginMigrationTestSchema+" CASCADE")
	}
	cleanup()
	t.Cleanup(cleanup)
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+zaloOriginMigrationTestSchema); err != nil {
		t.Fatalf("create isolated migration schema: %v", err)
	}
	if _, err := conn.Exec(ctx, `SELECT set_config('search_path', $1, false)`, zaloOriginMigrationTestSchema); err != nil {
		t.Fatalf("set isolated migration search path: %v", err)
	}

	if _, err := conn.Exec(ctx, `
		CREATE TABLE issue (
			id UUID PRIMARY KEY,
			origin_type TEXT NULL
		);
		ALTER TABLE issue ADD CONSTRAINT issue_origin_type_check
			CHECK (origin_type IN ('autopilot', 'quick_create', 'lark_chat', 'slack_chat', 'agent_create', 'dingtalk_chat', 'wecom_chat', 'telegram_chat'));
	`); err != nil {
		t.Fatalf("create pre-Zalo issue table: %v", err)
	}

	assertZaloOriginRejected(t, ctx, conn.Conn(), "00000000-0000-4000-8000-000000000001")

	applyZBSMigrationFile(t, ctx, conn.Conn(), "005_issue_origin_zalo_chat.up.sql")
	assertZaloOriginConstraint(t, ctx, conn.Conn(), false, true)
	if _, err := conn.Exec(ctx, `INSERT INTO issue (id, origin_type) VALUES ($1, 'zalo_chat')`, "00000000-0000-4000-8000-000000000002"); err != nil {
		t.Fatalf("insert zalo_chat after widening constraint: %v", err)
	}

	applyZBSMigrationFile(t, ctx, conn.Conn(), "006_issue_origin_zalo_chat_validate.up.sql")
	assertZaloOriginConstraint(t, ctx, conn.Conn(), true, true)

	applyZBSMigrationFile(t, ctx, conn.Conn(), "006_issue_origin_zalo_chat_validate.down.sql")
	assertZaloOriginConstraint(t, ctx, conn.Conn(), false, true)
	// The runner applies files outside a transaction; the guard must refuse
	// before dropping the widened constraint, leaving it intact.
	if _, err := conn.Exec(ctx, readZBSMigrationFile(t, "005_issue_origin_zalo_chat.down.sql")); err == nil || !strings.Contains(err.Error(), "Zalo issues remain") {
		t.Fatalf("rollback with Zalo rows: got %v, want refusal", err)
	}
	assertZaloOriginConstraint(t, ctx, conn.Conn(), false, true)
	if _, err := conn.Exec(ctx, `DELETE FROM issue WHERE origin_type = 'zalo_chat'`); err != nil {
		t.Fatalf("remove Zalo row before narrowing rollback: %v", err)
	}
	applyZBSMigrationFile(t, ctx, conn.Conn(), "005_issue_origin_zalo_chat.down.sql")
	assertZaloOriginConstraint(t, ctx, conn.Conn(), true, false)
	assertZaloOriginRejected(t, ctx, conn.Conn(), "00000000-0000-4000-8000-000000000003")
}

func assertZaloOriginConstraint(t *testing.T, ctx context.Context, conn *pgx.Conn, wantValidated, wantZalo bool) {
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
	if strings.Contains(definition, "zalo_chat") != wantZalo {
		t.Fatalf("constraint Zalo membership = %t, want %t: %s", strings.Contains(definition, "zalo_chat"), wantZalo, definition)
	}
}

func assertZaloOriginRejected(t *testing.T, ctx context.Context, conn *pgx.Conn, id string) {
	t.Helper()
	if _, err := conn.Exec(ctx, `INSERT INTO issue (id, origin_type) VALUES ($1, 'zalo_chat')`, id); !isCheckViolation(err) {
		t.Fatalf("insert zalo_chat under pre-Zalo constraint: got %v, want check violation", err)
	}
}
