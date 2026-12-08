package migrations

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

func realZBSMigrationsDir(t *testing.T) string {
	t.Helper()
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("resolve zbs lint test path")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(self), "..", "..", ZBSDirName))
}

func readZBSMigrationFile(t *testing.T, name string) string {
	t.Helper()
	contents, err := os.ReadFile(filepath.Join(realZBSMigrationsDir(t), name))
	if err != nil {
		t.Fatalf("read zbs migration %s: %v", name, err)
	}
	return string(contents)
}

func applyZBSMigrationFile(t *testing.T, ctx context.Context, conn interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, name string) {
	t.Helper()
	if _, err := conn.Exec(ctx, readZBSMigrationFile(t, name)); err != nil {
		t.Fatalf("apply zbs migration %s: %v", name, err)
	}
}

func zbsMigrationFiles(t *testing.T, pattern string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(realZBSMigrationsDir(t), pattern))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatalf("no zbs migrations match %s", pattern)
	}
	sort.Strings(files)
	return files
}

func TestZBSMigrationsAreNumberedFromOneWithoutGaps(t *testing.T) {
	for i, file := range zbsMigrationFiles(t, "*.up.sql") {
		prefix, _, _ := strings.Cut(filepath.Base(file), "_")
		number, err := strconv.Atoi(prefix)
		if err != nil || number != i+1 || prefix != fmt.Sprintf("%03d", i+1) {
			t.Errorf("%s: want prefix %03d", filepath.Base(file), i+1)
		}
	}
}

func TestZBSMigrationsHaveMatchingDirections(t *testing.T) {
	seen := map[string]map[string]bool{}
	for _, file := range zbsMigrationFiles(t, "*.sql") {
		stem, direction, ok := splitMigrationFilename(filepath.Base(file))
		if !ok {
			continue
		}
		if seen[stem] == nil {
			seen[stem] = map[string]bool{}
		}
		seen[stem][direction] = true
	}
	for stem, directions := range seen {
		if !directions["up"] || !directions["down"] {
			t.Errorf("zbs migration %s must have both directions", stem)
		}
	}
}

var (
	zbsSQLComment   = regexp.MustCompile(`--[^\n]*`)
	zbsCreatedNames = []*regexp.Regexp{
		regexp.MustCompile(`(?i)CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"?([a-z0-9_]+)"?`),
		regexp.MustCompile(`(?i)ADD\s+COLUMN\s+(?:IF\s+NOT\s+EXISTS\s+)?([a-z0-9_]+)`),
		regexp.MustCompile(`(?i)CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?(?:IF\s+NOT\s+EXISTS\s+)?([a-z0-9_]+)`),
		regexp.MustCompile(`(?i)ADD\s+CONSTRAINT\s+([a-z0-9_]+)`),
	}
	// Upstream constraints the fork widens; they keep their upstream names.
	zbsWidenedUpstreamConstraints = map[string]bool{
		"issue_origin_type_check":        true,
		"attachment_uploader_type_check": true,
	}
)

// Every object the fork creates must carry zbs, so an upstream table, column,
// index or constraint added later can never take the same name.
func TestZBSMigrationObjectsCarryThePrefix(t *testing.T) {
	for _, file := range zbsMigrationFiles(t, "*.sql") {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		body := zbsSQLComment.ReplaceAllString(string(raw), "")
		for _, pattern := range zbsCreatedNames {
			for _, match := range pattern.FindAllStringSubmatch(body, -1) {
				name := strings.ToLower(match[1])
				if !strings.Contains(name, "zbs") && !zbsWidenedUpstreamConstraints[name] {
					t.Errorf("%s: creates %q without the zbs prefix", filepath.Base(file), name)
				}
			}
		}
	}
}

// Fork objects never belong in the upstream directory.
func TestUpstreamMigrationsHoldNoZBSObjects(t *testing.T) {
	for _, file := range migrationFilesForLint(t, "*.sql") {
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(strings.ToLower(string(raw)), "zbs_") {
			t.Errorf("%s: upstream migration mentions a zbs_ object", filepath.Base(file))
		}
	}
}

func TestUnreviewedUpstreamCheckChangesFlagsNewRedefinitions(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("366_issue_origin_type.up.sql", "ALTER TABLE issue ADD CONSTRAINT issue_origin_type_check CHECK (origin_type IN ('a'));")
	write("600_issue_origin_feishu.up.sql", "ALTER TABLE issue ADD CONSTRAINT issue_origin_type_check CHECK (origin_type IN ('a','feishu_chat'));")
	write("601_attachment_kind.up.sql", "-- touches attachment_uploader_type_check\nALTER TABLE attachment DROP CONSTRAINT attachment_uploader_type_check;")
	write("602_unrelated.up.sql", "CREATE TABLE x (id int);")

	got := unreviewedUpstreamCheckChanges(t, dir, map[string]string{"601_attachment_kind": "037_attachment_guest_rewiden"})
	if len(got) != 1 || got[0] != "600_issue_origin_feishu" {
		t.Fatalf("unreviewed = %v, want [600_issue_origin_feishu]", got)
	}
}

// zbsReviewedUpstreamCheckChanges records upstream migrations after the fork
// base that redefine a CHECK the fork widens, mapped to the zbs migration that
// rewidened it with the union of upstream's values and the fork's. Add an
// entry only together with that zbs migration.
var zbsReviewedUpstreamCheckChanges = map[string]string{
	"667_issue_origin_weixin_chat":          "005_issue_origin_zalo_chat_rewiden",
	"668_issue_origin_weixin_chat_validate": "005_issue_origin_zalo_chat_rewiden",
}

// zbsUpstreamBaseVersion is the last upstream migration the fork's widened
// CHECKs were written against.
const zbsUpstreamBaseVersion = 563

// unreviewedUpstreamCheckChanges lists upstream up-migrations numbered after
// zbsUpstreamBaseVersion that mention a fork-widened CHECK and have no review
// entry. On upgraded databases such a migration runs after the fork's and can
// drop the fork's values; on fresh ones the fork's runs last and can drop
// upstream's new values.
func unreviewedUpstreamCheckChanges(t *testing.T, dir string, reviewed map[string]string) []string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "*.up.sql"))
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(files)
	var unreviewed []string
	for _, file := range files {
		version := ExtractVersion(file)
		prefix, _, _ := strings.Cut(version, "_")
		number, err := strconv.Atoi(prefix)
		if err != nil || number <= zbsUpstreamBaseVersion {
			continue
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		body := string(raw)
		for name := range zbsWidenedUpstreamConstraints {
			if strings.Contains(body, name) && reviewed[version] == "" {
				unreviewed = append(unreviewed, version)
				break
			}
		}
	}
	return unreviewed
}

func TestUpstreamDoesNotRedefineForkWidenedChecksUnreviewed(t *testing.T) {
	for _, version := range unreviewedUpstreamCheckChanges(t, realMigrationsDir(t), zbsReviewedUpstreamCheckChanges) {
		t.Errorf("upstream migration %s redefines a CHECK the fork widens (%v); add a zbs migration that recreates it with upstream's values plus the fork's, then record it in zbsReviewedUpstreamCheckChanges",
			version, []string{"issue_origin_type_check +'zalo_chat'", "attachment_uploader_type_check +'guest'"})
	}
}
