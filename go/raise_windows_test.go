package download

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/openabstractions/abstraction-identity/go/recordfile"
	"golang.org/x/sys/windows"
)

func TestRaisesHeldReaderAllowsPersistedReplace(t *testing.T) {
	path := filepath.Join(t.TempDir(), RaisesName)
	raises := &Raises{Path: path}
	if err := raises.Raise("first"); err != nil {
		t.Fatal(err)
	}
	held, err := recordfile.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	if err := raises.Raise("second"); err != nil {
		t.Fatalf("the persisted reader prevented replacement: %v", err)
	}
	var before []string
	if err := json.NewDecoder(held).Decode(&before); err != nil || !slices.Equal(before, []string{"first"}) {
		t.Fatalf("the held reader saw %v, %v", before, err)
	}
	reopened := &Raises{Path: path}
	if !reopened.Has("first") || !reopened.Has("second") {
		t.Fatal("the restarted reader did not see both persisted raises")
	}
}

func TestRaisesLoadsWhileNativeHandleHasDeleteAccess(t *testing.T) {
	path := filepath.Join(t.TempDir(), RaisesName)
	if err := os.WriteFile(path, []byte(`["persisted"]`), 0o600); err != nil {
		t.Fatal(err)
	}
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	held, err := windows.CreateFile(name, windows.DELETE,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(held)
	if _, err := os.ReadFile(path); !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
		t.Fatalf("the old reader could not distinguish the fixture: %v", err)
	}
	if !(&Raises{Path: path}).Has("persisted") {
		t.Fatal("the runtime's persisted reader refused a compatible native handle")
	}
}

func TestRaisesReaderKeepsRefusedStateUnread(t *testing.T) {
	path := filepath.Join(t.TempDir(), RaisesName)
	if err := os.WriteFile(path, []byte(`["persisted"]`), 0o600); err != nil {
		t.Fatal(err)
	}
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	blocker, err := windows.CreateFile(name, windows.GENERIC_READ,
		0, nil, windows.OPEN_EXISTING, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(blocker)
	if f, err := os.Open(path); err == nil {
		f.Close()
		t.Skip("this process opens a file past a handle that shares nothing")
	}
	if _, err := readRaises(path); !errors.Is(err, windows.ERROR_SHARING_VIOLATION) {
		t.Fatalf("the native read answered %v", err)
	}
	if (&Raises{Path: path}).Has("persisted") {
		t.Fatal("the refused record was loaded")
	}
}

func TestRaisesReaderPreservesWindowsPathSpelling(t *testing.T) {
	t.Run("long", func(t *testing.T) {
		dir := t.TempDir()
		for _, name := range []string{"a", "b", "c"} {
			dir = filepath.Join(dir, strings.Repeat(name, 100))
		}
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, RaisesName)
		if err := os.WriteFile(path, []byte(`["long"]`), 0o600); err != nil {
			t.Fatal(err)
		}
		if !(&Raises{Path: path}).Has("long") {
			t.Fatal("the existing long-path record was not loaded")
		}
	})
	t.Run("verbatim", func(t *testing.T) {
		root := t.TempDir()
		normal := filepath.Join(root, "runtime")
		verbatim := `\\?\` + filepath.Join(root, "runtime.")
		for dir, bytes := range map[string]string{
			normal: `["other"]`, verbatim: `["exact"]`,
		} {
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, RaisesName), []byte(bytes), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		t.Cleanup(func() { os.RemoveAll(verbatim) })
		raises := &Raises{Path: filepath.Join(verbatim, RaisesName)}
		if !raises.Has("exact") || raises.Has("other") {
			t.Fatal("the verbatim read did not preserve the exact directory")
		}
	})
	t.Run("link", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), RaisesName)
		target := filepath.Join(t.TempDir(), "persisted")
		if err := os.WriteFile(target, []byte(`["linked"]`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, path); err != nil {
			if errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD) {
				t.Skip("the test process cannot create symbolic links")
			}
			t.Fatal(err)
		}
		if !(&Raises{Path: path}).Has("linked") {
			t.Fatal("the preexisting linked record was not loaded")
		}
	})
}
