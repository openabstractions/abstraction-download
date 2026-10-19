package download

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	identity "github.com/openabstractions/abstraction-identity"
)

// [DL-R54, amendment §2] The runtime's account keeps one 32-byte key with its
// state. It is given to that account alone, kept across a restart, and a
// lost or unreadable key is replaced by a new one with one log line.
func TestTheAccountKeyStaysWithItsAccount(t *testing.T) {
	var lines []string
	log := accountKeyLog
	accountKeyLog = func(format string, args ...any) { lines = append(lines, fmt.Sprintf(format, args...)) }
	t.Cleanup(func() { accountKeyLog = log; UseAccountKey("", "", "") })
	path := filepath.Join(t.TempDir(), "state", AccountKeyName)
	me := identity.Subject{AccountKind: "windows", Account: "S-1-5-21-1"}

	UseAccountKey(path, me.AccountKind, me.Account)
	first, ok := LocalAccountKey(me)
	if !ok || len(first) != accountKeyBytes || len(lines) != 1 {
		t.Fatalf("first key %d bytes, %v, lines %q", len(first), ok, lines)
	}
	for _, other := range []identity.Subject{{AccountKind: "windows", Account: "S-1-5-21-2"}, {AccountKind: "posix", Account: me.Account}, {}} {
		if _, ok := LocalAccountKey(other); ok {
			t.Fatalf("account %+v was given the runtime account's key", other)
		}
	}

	// A restart reads the same key and says nothing.
	UseAccountKey(path, me.AccountKind, me.Account)
	again, ok := LocalAccountKey(me)
	if !ok || !bytes.Equal(again, first) || len(lines) != 1 {
		t.Fatalf("the key changed across a restart, or a line was written: %q", lines)
	}

	// A lost key is replaced, with one line.
	if err := os.WriteFile(path, []byte("deadbeef"), 0o600); err != nil {
		t.Fatal(err)
	}
	UseAccountKey(path, me.AccountKind, me.Account)
	fresh, ok := LocalAccountKey(me)
	if !ok || bytes.Equal(fresh, first) || len(lines) != 2 || !strings.Contains(lines[1], "could not be read") {
		t.Fatalf("lost key: new=%v lines %q", !bytes.Equal(fresh, first), lines)
	}
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(entries) != 1 {
		t.Fatalf("the state folder holds %d files: %v", len(entries), err)
	}

	// Turned off, no account has a key.
	UseAccountKey("", "", "")
	if _, ok := LocalAccountKey(me); ok {
		t.Fatal("a key without a state file")
	}
}
