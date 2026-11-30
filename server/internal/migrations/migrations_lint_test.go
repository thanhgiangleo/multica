package migrations

import (
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
)

func TestMigrationNumericPrefixesAreUnique(t *testing.T) {
	files := migrationFilesForLint(t, "*.up.sql")

	// The ZBS stage carried these four migrations under the same numeric
	// prefixes as upstream v0.13.0. Their full migration stems differ and stay
	// in schema_migrations for upgrade compatibility; no other prefix collision
	// is intentional.
	allowedCollisions := map[int][]string{
		595: {"595_chat_message_content_search_index", "595_issue_view_preference_sidebar"},
		596: {"596_chat_message_user_state", "596_issue_view_preference_sidebar_projects"},
		597: {"597_chat_message_user_state_open_index", "597_issue_unread"},
		598: {"598_chat_message_user_state_session_index", "598_issue_unread_unique_index"},
	}
	stemsByNumber := make(map[int][]string)
	for _, file := range files {
		stem, _, ok := splitMigrationFilename(filepath.Base(file))
		if !ok {
			continue
		}
		prefix, _, ok := strings.Cut(stem, "_")
		if !ok {
			continue
		}
		number, err := strconv.Atoi(prefix)
		if err == nil && number >= 129 {
			stemsByNumber[number] = append(stemsByNumber[number], stem)
		}
	}

	for number, stems := range stemsByNumber {
		if len(stems) == 1 {
			continue
		}
		allowed, ok := allowedCollisions[number]
		if !ok || len(stems) != len(allowed) || !sameMigrationStems(stems, allowed) {
			t.Errorf("migrations %v share numeric prefix %d; only known ZBS/upstream collisions are allowed", stems, number)
		}
	}
	for number, allowed := range allowedCollisions {
		if !sameMigrationStems(stemsByNumber[number], allowed) {
			t.Errorf("expected ZBS/upstream collision %v at prefix %d, got %v", allowed, number, stemsByNumber[number])
		}
	}
}

func sameMigrationStems(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	seen := make(map[string]int, len(a))
	for _, stem := range a {
		seen[stem]++
	}
	for _, stem := range b {
		if seen[stem] == 0 {
			return false
		}
		seen[stem]--
	}
	return true
}

func TestMigrationFilesHaveMatchingDirections(t *testing.T) {
	files := migrationFilesForLint(t, "*.sql")

	directionsByStem := make(map[string]map[string]bool)
	for _, file := range files {
		stem, direction, ok := splitMigrationFilename(filepath.Base(file))
		if !ok {
			continue
		}
		if directionsByStem[stem] == nil {
			directionsByStem[stem] = make(map[string]bool)
		}
		directionsByStem[stem][direction] = true
	}

	for stem, directions := range directionsByStem {
		if !directions["up"] || !directions["down"] {
			t.Errorf("migration %s must have both .up.sql and .down.sql files", stem)
		}
	}
}

func migrationFilesForLint(t *testing.T, pattern string) []string {
	t.Helper()

	dir := realMigrationsDir(t)
	files, err := filepath.Glob(filepath.Join(dir, pattern))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatalf("no migration files matched %s in %s", pattern, dir)
	}
	sort.Strings(files)
	return files
}

func realMigrationsDir(t *testing.T) string {
	t.Helper()

	// Relative to the package directory go test runs in; runtime.Caller
	// would return a module path under -trimpath.
	dir, err := filepath.Abs(filepath.Join("..", "..", "migrations"))
	if err != nil {
		t.Fatalf("resolve migrations dir: %v", err)
	}
	return dir
}

func splitMigrationFilename(name string) (stem, direction string, ok bool) {
	for _, candidateDirection := range []string{"up", "down"} {
		suffix := fmt.Sprintf(".%s.sql", candidateDirection)
		if strings.HasSuffix(name, suffix) {
			return strings.TrimSuffix(name, suffix), candidateDirection, true
		}
	}
	return "", "", false
}
