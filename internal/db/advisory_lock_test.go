package db

import "testing"

func TestRelayCursorLockKeyScopesByCursor(t *testing.T) {
	a := RelayCursorLockKey("relay_blend")
	b := RelayCursorLockKey("relay_other")
	if a == b {
		t.Fatalf("different cursors share lock key %q", a)
	}
	if a != RelayCursorLockKey(" relay_blend ") {
		t.Fatalf("cursor lock key should normalize surrounding whitespace")
	}
}
