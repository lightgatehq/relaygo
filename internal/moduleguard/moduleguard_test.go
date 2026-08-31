// Package moduleguard holds a repository-wide invariant check.
package moduleguard

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The adapter library moved from github.com/daccred/lidapters to
// github.com/lightgatehq/lidapters. Both paths still resolve — the old one is
// permanently cached by the module proxy — so a stale import would build green
// and silently pull a different module. This test fails the build instead.
func TestNoLegacyLidaptersImportPath(t *testing.T) {
	self, root := selfAndRoot(t)

	// Split so this file's own mention of the path doesn't trip the check.
	legacy := "github.com/daccred" + "/lidapters"

	err := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "vendor", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		if path == self {
			return nil
		}
		switch filepath.Ext(path) {
		case ".go", ".md", ".mod", ".sum", ".yml", ".yaml":
		default:
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if strings.Contains(string(b), legacy) {
			rel, _ := filepath.Rel(root, path)
			t.Errorf("%s references %s; rewrite it to github.com/lightgatehq/lidapters", rel, legacy)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", root, err)
	}
}

// selfAndRoot returns this source file's path and the repository root.
func selfAndRoot(t *testing.T) (self, root string) {
	t.Helper()
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate this source file")
	}
	// .../internal/moduleguard/moduleguard_test.go -> repo root
	root = filepath.Dir(filepath.Dir(filepath.Dir(self)))
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("no go.mod at inferred repo root %s: %v", root, err)
	}
	return self, root
}
