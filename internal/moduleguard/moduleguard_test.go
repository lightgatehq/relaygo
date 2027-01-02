// Package moduleguard holds a repository-wide invariant check.
package moduleguard

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The adapter library moved twice: from github.com/daccred/lidapters to
// github.com/lightgatehq/lidapters, then into this repository as
// internal/lidapters. Both old module paths still resolve — the module proxy
// caches them permanently — so a stale import would build green and silently
// pull a different copy of the adapters. This test fails the build instead.
//
// Only files tracked by git are checked. Nested checkouts (scratch clones,
// detached worktrees) live inside the repository directory but are not part of
// this branch, and their contents must not decide whether it builds.
func TestNoLegacyLidaptersImportPath(t *testing.T) {
	self, root := selfAndRoot(t)

	// Split so this file's own mentions of the paths don't trip the check.
	legacy := []string{
		"github.com/daccred" + "/lidapters",
		"github.com/lightgatehq" + "/lidapters",
	}

	// The docs that explain the move may name the old module.
	explainsMove := map[string]bool{
		"README.md":                    true,
		"internal/lidapters/README.md": true,
	}

	for _, rel := range trackedFiles(t, root) {
		switch filepath.Ext(rel) {
		case ".go", ".md", ".mod", ".sum", ".yml", ".yaml":
		default:
			continue
		}
		path := filepath.Join(root, rel)
		if path == self || explainsMove[rel] {
			continue
		}
		b, err := os.ReadFile(path)
		if err != nil {
			if os.IsNotExist(err) {
				continue // staged deletion
			}
			t.Fatalf("reading %s: %v", rel, err)
		}
		for _, old := range legacy {
			if strings.Contains(string(b), old) {
				t.Errorf("%s references %s; rewrite it to github.com/orion/lightgate-relay/internal/lidapters", rel, old)
			}
		}
	}
}

// trackedFiles lists the repository's git-tracked paths, relative to root.
func trackedFiles(t *testing.T, root string) []string {
	t.Helper()
	cmd := exec.Command("git", "-C", root, "ls-files", "-z")
	out, err := cmd.Output()
	if err != nil {
		t.Skipf("git ls-files unavailable in %s: %v", root, err)
	}
	var files []string
	for _, f := range strings.Split(string(out), "\x00") {
		if f != "" {
			files = append(files, f)
		}
	}
	if len(files) == 0 {
		t.Fatalf("git ls-files returned nothing for %s", root)
	}
	return files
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
