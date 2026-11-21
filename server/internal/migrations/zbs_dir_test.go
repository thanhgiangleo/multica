package migrations

import (
	"os"
	"path/filepath"
	"testing"
)

func writeTestMigration(t *testing.T, dir, name string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte("SELECT 1;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func baseNames(paths []string) []string {
	names := make([]string, len(paths))
	for i, p := range paths {
		names[i] = filepath.Base(p)
	}
	return names
}

func TestZBSFilesResolveTheSiblingDirectoryInOrder(t *testing.T) {
	root := t.TempDir()
	upstream := filepath.Join(root, "server", "migrations")
	zbs := filepath.Join(root, "server", ZBSDirName)
	writeTestMigration(t, upstream, "001_upstream.up.sql")
	for _, name := range []string{"002_second.up.sql", "001_first.up.sql", "001_first.down.sql", "002_second.down.sql"} {
		writeTestMigration(t, zbs, name)
	}
	t.Chdir(root)

	up, err := ZBSFiles("up")
	if err != nil {
		t.Fatalf("ZBSFiles(up): %v", err)
	}
	if got, want := baseNames(up), []string{"001_first.up.sql", "002_second.up.sql"}; !equalNames(got, want) {
		t.Fatalf("up = %v, want %v", got, want)
	}
	down, err := ZBSFiles("down")
	if err != nil {
		t.Fatalf("ZBSFiles(down): %v", err)
	}
	if got, want := baseNames(down), []string{"002_second.down.sql", "001_first.down.sql"}; !equalNames(got, want) {
		t.Fatalf("down = %v, want %v", got, want)
	}
	versions, err := ZBSAllVersions()
	if err != nil {
		t.Fatalf("ZBSAllVersions: %v", err)
	}
	if want := []string{"001_first", "002_second"}; !equalNames(versions, want) {
		t.Fatalf("versions = %v, want %v", versions, want)
	}
}

func TestZBSFilesFailWithoutTheDirectory(t *testing.T) {
	root := t.TempDir()
	writeTestMigration(t, filepath.Join(root, "server", "migrations"), "001_upstream.up.sql")
	t.Chdir(root)
	if _, err := ZBSFiles("up"); err == nil {
		t.Fatal("ZBSFiles succeeded without server/migrations_zbs; a deploy missing the fork set must fail")
	}
}

func equalNames(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
