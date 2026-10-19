package archive

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// One failed reading of the archive folder setting pauses the write-back
// with the copy still queued. The next archive event that reads the
// setting resumes it, and the entry lands without another download.
func TestWriteBackResumesAfterOneFailedSettingRead(t *testing.T) {
	folder := fixture(t)
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline.Add(-time.Second))
		defer cancel()
	}
	var failNext, injected atomic.Bool
	read := func() (string, bool) {
		if failNext.Swap(false) {
			return "", false
		}
		return folder, true
	}
	t.Cleanup(UseFolderSettingContext(withoutDeadline(read), nil))
	t.Cleanup(func() { archiveFolderUnavailable.Store(false) })
	savedBefore, savedResume := beforeRename, resumedAfterRead
	t.Cleanup(func() { beforeRename, resumedAfterRead = savedBefore, savedResume })
	// The one failure lands on the check just before the copy's rename.
	beforeRename = func() {
		if injected.CompareAndSwap(false, true) {
			failNext.Store(true)
		}
	}
	settled := make(chan struct{})
	resumedAfterRead = sync.OnceFunc(func() { close(settled) })

	body := bytes.Repeat([]byte("resumed write-back "), 512)
	w := wantOf(body)
	entry := mustEntry(t, folder, w.SHA256)
	Keep(putNamed(t, t.TempDir(), "download.bin", body), w.SHA256)
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) || !injected.Load() {
		t.Fatalf("the failed reading did not pause the copy: %v", err)
	}
	if n := queueLen(t); n != 1 {
		t.Fatalf("the paused write-back kept %d queued copies, want 1", n)
	}

	// A Panel read of the setting is the next archive event.
	if got := Folder(); got != folder {
		t.Fatalf("Folder() = %q, want %q", got, folder)
	}
	select {
	case <-settled:
	case <-ctx.Done():
		t.Fatal("the write-back did not resume after the setting was read")
	}
	if kept, err := os.ReadFile(entry); err != nil || !bytes.Equal(kept, body) {
		t.Fatalf("the archive entry is not the download: %v", err)
	}
	if n := queueLen(t); n != 0 {
		t.Fatalf("the write-back queue kept %d entries", n)
	}
}

// A Context source bound without a fresh reader serves model archive
// admission with its ordinary reader, for the runtime's own folder and for
// an inherited account folder (ruling 2026-12-06).
func TestContextSettingWithoutFreshServesModelAdmission(t *testing.T) {
	folder := fixture(t)
	t.Cleanup(UseFolderSettingContext(func(context.Context) (string, bool) { return folder, true }, nil))
	if got, known, _ := freshModelFolder(); !known || got != folder {
		t.Fatalf("model admission read %q known=%v, want %q", got, known, folder)
	}
	account := t.TempDir()
	t.Cleanup(UseFolderSettingContext(func(context.Context) (string, bool) { return "", true }, nil))
	t.Cleanup(UseAccountFolderSettingContext(t.TempDir(), func(context.Context) (string, bool) { return account, true }, nil))
	if got, known, source := freshModelFolder(); !known || got != account || source == nil {
		t.Fatalf("model admission read %q known=%v from the account %v, want %q", got, known, source != nil, account)
	}
}
