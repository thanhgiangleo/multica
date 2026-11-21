package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// zbsMigrationBuilds maps each fork up migration to the indexes it builds
// concurrently, read from server/migrations_zbs.
func zbsMigrationBuilds(t *testing.T) map[string][]string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join("..", "..", "migrations_zbs", "*.up.sql"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("read zbs migrations: %v (%d files)", err, len(paths))
	}
	builds := make(map[string][]string, len(paths))
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		version := strings.TrimSuffix(filepath.Base(path), ".up.sql")
		for _, match := range concurrentIndexNamePattern.FindAllSubmatch(stripSQLLineComments(raw), -1) {
			builds[version] = append(builds[version], string(match[1]))
		}
	}
	return builds
}

func TestEveryZBSConcurrentBuildHasCleanup(t *testing.T) {
	hooks := zbsHooksForDirection("up")
	builds := zbsMigrationBuilds(t)
	for version, indexes := range builds {
		if len(indexes) == 0 {
			continue
		}
		if len(indexes) != 1 {
			t.Errorf("%s: %d concurrent builds; cleanup supports exactly one", version, len(indexes))
			continue
		}
		if got := zbsConcurrentIndexCleanups[version]; got != indexes[0] {
			t.Errorf("%s: cleanup registers %q, migration builds %q", version, got, indexes[0])
		}
		if hooks[version] == nil {
			t.Errorf("%s: no pre-migration hook", version)
		}
	}
	for version := range zbsConcurrentIndexCleanups {
		if len(builds[version]) == 0 {
			t.Errorf("%s: cleanup registered but no zbs migration builds it", version)
		}
	}
}
