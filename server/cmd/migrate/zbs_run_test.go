package main

import (
	"context"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// The fork set depends on upstream tables, so it must run after upstream on
// up and before upstream on down; each set records itself in its own table.
func TestRunAllMigrationsOrdersTheFork(t *testing.T) {
	pool := openTestPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	schema := createScratchSchema(t, ctx, pool, "zbs_run_")
	q := pgx.Identifier{schema}.Sanitize()
	dir := t.TempDir()
	write := func(name, sql string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(sql), 0o644); err != nil {
			t.Fatal(err)
		}
		return path
	}
	baseUp := write("001_base.up.sql", "CREATE TABLE "+q+".base (id int);")
	baseDown := write("001_base.down.sql", "DROP TABLE "+q+".base;")
	extUp := write("001_ext.up.sql", "ALTER TABLE "+q+".base ADD COLUMN zbs_flag boolean;")
	extDown := write("001_ext.down.sql", "ALTER TABLE "+q+".base DROP COLUMN zbs_flag;")

	lock := int64(rand.Uint64()&0x7fffffffffffffff) | 1
	opts := func(direction string, upstream, fork []string) (runOptions, runOptions) {
		return runOptions{Direction: direction, Files: upstream, SchemaMigrationsTable: schema + ".schema_migrations", AdvisoryLockKey: lock},
			runOptions{Direction: direction, Files: fork, SchemaMigrationsTable: schema + "." + zbsSchemaMigrationsTable, AdvisoryLockKey: lock}
	}
	versions := func(table string) []string {
		t.Helper()
		rows, err := pool.Query(ctx, "SELECT version FROM "+q+"."+pgx.Identifier{table}.Sanitize()+" ORDER BY version")
		if err != nil {
			t.Fatalf("read %s: %v", table, err)
		}
		got, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatalf("collect %s: %v", table, err)
		}
		return got
	}

	up, forkUp := opts("up", []string{baseUp}, []string{extUp})
	if err := runAllMigrations(ctx, pool, up, forkUp); err != nil {
		t.Fatalf("up: %v", err)
	}
	if got := versions("schema_migrations"); len(got) != 1 || got[0] != "001_base" {
		t.Fatalf("upstream versions = %v", got)
	}
	if got := versions(zbsSchemaMigrationsTable); len(got) != 1 || got[0] != "001_ext" {
		t.Fatalf("zbs versions = %v", got)
	}

	down, forkDown := opts("down", []string{baseDown}, []string{extDown})
	if err := runAllMigrations(ctx, pool, down, forkDown); err != nil {
		t.Fatalf("down: %v", err)
	}
	if got := versions("schema_migrations"); len(got) != 0 {
		t.Fatalf("upstream versions after down = %v", got)
	}
	if got := versions(zbsSchemaMigrationsTable); len(got) != 0 {
		t.Fatalf("zbs versions after down = %v", got)
	}
}

// A database that still records the fork migrations under their old upstream
// numbers must be converted first. Running the zbs set on it would create a
// second, empty copy of every fork table next to the real data.
func TestRunAllMigrationsRefusesUnconvertedForkSchema(t *testing.T) {
	pool := openTestPool(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	schema := createScratchSchema(t, ctx, pool, "zbs_legacy_")
	q := pgx.Identifier{schema}.Sanitize()
	if _, err := pool.Exec(ctx, "CREATE TABLE "+q+".schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "INSERT INTO "+q+".schema_migrations (version) VALUES ('564_telegram_chat_owner_visibility')"); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	forkUp := filepath.Join(dir, "001_telegram_chat_owner_visibility.up.sql")
	if err := os.WriteFile(forkUp, []byte("CREATE TABLE "+q+".zbs_should_not_exist (id int);"), 0o644); err != nil {
		t.Fatal(err)
	}
	lock := int64(rand.Uint64()&0x7fffffffffffffff) | 1
	err := runAllMigrations(ctx, pool,
		runOptions{Direction: "up", SchemaMigrationsTable: schema + ".schema_migrations", AdvisoryLockKey: lock},
		runOptions{Direction: "up", Files: []string{forkUp}, SchemaMigrationsTable: schema + "." + zbsSchemaMigrationsTable, AdvisoryLockKey: lock})
	if err == nil || !strings.Contains(err.Error(), "convert-legacy-fork-schema.sql") {
		t.Fatalf("runAllMigrations on an unconverted database: err = %v, want a pointer to the conversion script", err)
	}
	var created bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", schema+".zbs_should_not_exist").Scan(&created); err != nil || created {
		t.Fatalf("zbs migration ran on an unconverted database (created=%v err=%v)", created, err)
	}
}
