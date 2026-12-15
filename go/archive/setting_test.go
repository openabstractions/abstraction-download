package archive

import (
	"context"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// The archive folder setting refuses a device path and a drive's root, so
// OA never writes its copies at a drive root or into a device namespace
// (architect ruling 2026-11-23, B3 security scope). A share's root stays a
// folder the person may choose.
func TestCheckFolderRefusesDevicePathsAndDriveRoots(t *testing.T) {
	var refused, admitted []string
	if runtime.GOOS == "windows" {
		refused = []string{`C:\`, `C:`, `d:\.`, `\\.\pipe\archive`, `\\?\C:\Archive`, `\\.\PhysicalDrive0`, `\??\C:\Archive`,
			`//./pipe/archive`, `C:\Archive\NUL`, `C:\con\models`, `C:\Archive\COM1.txt`, `C:\lpt9`, `C:\Archive\aux .x`, `C:\CONIN$`, `C:\models\COM²`,
			`relative\folder`, "C:\\Archive\x00",
			`C:\...`, `C:\.. .`, `D:\Archive.`, `D:\Archive :`, `D:\Archive:s`, `D:\x::$INDEX_ALLOCATION`, `C:\Archive\CON:`, `\\localhost\C$\...`,
			`\\localhost\pipe\archive`, `\\127.0.0.1\PIPE\x`, `\\host\mailslot\x`, `\\host\IPC$`, `\\localhost\C$`, `\\localhost\c$\`}
		admitted = []string{`D:\Archive`, `\\nas\share`, `\\nas\share\models`, `C:\Users\me\Console`, `C:\Archive\COM10`, `C:\Archive\nul-models`,
			`\\localhost\C$\Archive`, `\\nas\pipes`, `D:\a.b\models`}
	} else {
		refused = []string{"/", "/dev", "/dev/sda1", "/proc/self/fd", "/sys/block", "relative/folder", "/srv/a\x00b"}
		admitted = []string{"/srv/archive", "/mnt/nas/models", "/home/me/devices"}
	}
	for _, folder := range refused {
		if got, err := CheckFolder(folder); err == nil {
			t.Errorf("CheckFolder(%q) admitted %q", folder, got)
		}
	}
	for _, folder := range admitted {
		if _, err := CheckFolder(folder); err != nil {
			t.Errorf("CheckFolder(%q): %v", folder, err)
		}
	}
	UseState(filepath.Join(t.TempDir(), "state"))
	t.Cleanup(func() { UseState("") })
	if err := SetFolder(context.Background(), refused[0]); err == nil {
		t.Fatalf("SetFolder saved %q", refused[0])
	}
	if Folder() != "" {
		t.Fatalf("a refused folder was saved: %q", Folder())
	}
}

// The setting is the folder's source. The state file follows it, once per
// change, for the archive's readers that read no setting, and a refused
// setting turns the archive off with one log line. A setting that cannot be
// read now leaves the state file's folder in force.
func TestFolderSettingIsTheSourceAndTheStateFileFollows(t *testing.T) {
	UseState(filepath.Join(t.TempDir(), "state"))
	t.Cleanup(func() { UseState("") })
	var lines []string
	saved := logf
	logf = func(format string, args ...any) { lines = append(lines, format) }
	t.Cleanup(func() { logf = saved })
	first, second := filepath.Join(t.TempDir(), "first"), filepath.Join(t.TempDir(), "second")
	if err := SetFolder(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	value, readable := second, true
	UseFolderSetting(func() (string, bool) { mu.Lock(); defer mu.Unlock(); return value, readable })
	t.Cleanup(func() { UseFolderSetting(nil); projection.Lock(); projection.done = false; projection.Unlock() })
	if got := Folder(); got != second {
		t.Fatalf("Folder = %q, want the setting %q", got, second)
	}
	if got := readSetting().Folder; got != second {
		t.Fatalf("state file folder = %q, want %q", got, second)
	}
	mu.Lock()
	readable = false
	mu.Unlock()
	if got := Folder(); got != second {
		t.Fatalf("an unreadable setting gave %q, want the state file's %q", got, second)
	}
	refused := `\\.\pipe\x`
	if runtime.GOOS != "windows" {
		refused = "/dev/x"
	}
	// The process logs a refused value once; this run starts with none seen.
	refusedSettings.Delete(refused)
	mu.Lock()
	value, readable = refused, true
	mu.Unlock()
	for range 3 {
		if got := Folder(); got != "" {
			t.Fatalf("a refused setting gave %q", got)
		}
	}
	refusals := 0
	for _, line := range lines {
		if strings.HasPrefix(line, "ignored the download archive setting") {
			refusals++
		}
	}
	if refusals != 1 {
		t.Fatalf("refused setting logged %d lines: %q", refusals, lines)
	}
	if got := readSetting().Folder; got != "" {
		t.Fatalf("state file kept %q after a refused setting", got)
	}
}

func TestInheritedArchiveUsesAccountKeepAndStaysOutOfLocalState(t *testing.T) {
	ctx := t.Context()
	accountState, accountFolder := t.TempDir(), t.TempDir()
	UseState(accountState)
	if err := SetFolder(ctx, accountFolder); err != nil {
		t.Fatal(err)
	}
	if err := SetKeep(ctx, false); err != nil {
		t.Fatal(err)
	}
	localState := t.TempDir()
	UseState(localState)
	UseAccountFolderSetting(accountState, func() (string, bool) { return accountFolder, true })
	var localFolder string
	UseFolderSetting(func() (string, bool) { return localFolder, true })
	t.Cleanup(func() {
		UseAccountFolderSetting("", nil)
		UseFolderSetting(nil)
		UseState("")
	})
	if got := Folder(); got != accountFolder || KeepCopies() {
		t.Fatal("the isolated runtime did not inherit the account archive and Keep preference")
	}
	if readSetting().Folder != "" {
		t.Fatal("the inherited folder was persisted as a local override")
	}
	localFolder = t.TempDir()
	if got := Folder(); got != localFolder || !KeepCopies() {
		t.Fatal("the runtime's own archive did not take precedence")
	}
}
