package migrations

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// zbs: the fork's migrations live in a sibling directory with their own
// bookkeeping table, so upstream numbering can never collide with them.

// ZBSDirName is the fork migration directory, next to the upstream one.
const ZBSDirName = "migrations_zbs"

// ZBSDir returns the fork migration directory beside ResolveDir's result.
// Resolving it as a sibling avoids the leaf-name search, which can match the
// Go package directory server/internal/migrations.
func ZBSDir() (string, error) {
	upstream, err := ResolveDir()
	if err != nil {
		return "", err
	}
	dir := filepath.Join(filepath.Dir(upstream), ZBSDirName)
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("zbs migrations directory not found next to %s", upstream)
	}
	return dir, nil
}

// ZBSFiles returns the fork's migration files for one direction, in apply
// order: ascending for up, descending for down.
func ZBSFiles(direction string) ([]string, error) {
	dir, err := ZBSDir()
	if err != nil {
		return nil, err
	}
	files, err := filepath.Glob(filepath.Join(dir, "*."+direction+".sql"))
	if err != nil {
		return nil, err
	}
	if direction == "down" {
		sort.Sort(sort.Reverse(sort.StringSlice(files)))
	} else {
		sort.Strings(files)
	}
	return files, nil
}

// ZBSAllVersions returns every fork up-migration version in apply order. The
// readiness check requires all of them in schema_migrations_zbs.
func ZBSAllVersions() ([]string, error) {
	files, err := ZBSFiles("up")
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no zbs up migrations found")
	}
	versions := make([]string, len(files))
	for i, f := range files {
		versions[i] = ExtractVersion(f)
	}
	return versions, nil
}
