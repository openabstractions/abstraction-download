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

// A folder that answers after the probe bound stops the write-back with the
// copy queued. That late answer resumes it, and the entry lands without
// another download.
func TestWriteBackResumesWhenASlowFolderAnswers(t *testing.T) {
	folder := fixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	if deadline, ok := t.Deadline(); ok {
		ctx, cancel = context.WithDeadline(t.Context(), deadline.Add(-time.Second))
	}
	defer cancel()
	savedStat, savedProbe, savedResume := folderStat, probeTimeout, resumedAfterRead
	t.Cleanup(func() {
		folderStat, probeTimeout, resumedAfterRead = savedStat, savedProbe, savedResume
		archiveFolderSlow.Store(false)
	})
	release := make(chan struct{})
	// entered closes once the probe's stat runs. The probe starts it on its
	// own goroutine and stops waiting after probeTimeout, which can pass
	// before that goroutine is scheduled at all.
	entered := make(chan struct{})
	var held atomic.Bool
	folderStat = func(path string) (os.FileInfo, error) {
		if held.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
		return os.Stat(path)
	}
	probeTimeout = time.Millisecond
	// Every probe of this copy has the short bound, and each late answer
	// resumes the write-back again; the test waits for the entry.
	settled := make(chan struct{}, 1)
	resumedAfterRead = func() {
		select {
		case settled <- struct{}{}:
		default:
		}
	}

	body := bytes.Repeat([]byte("slow folder write-back "), 512)
	w := wantOf(body)
	entry := mustEntry(t, folder, w.SHA256)
	Keep(putNamed(t, t.TempDir(), "download.bin", body), w.SHA256)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("the write-back never probed the folder")
	}
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the slow folder did not stop the copy: %v", err)
	}
	if n := queueLen(t); n != 1 {
		t.Fatalf("the stopped write-back kept %d queued copies, want 1", n)
	}

	close(release)
	for {
		if _, err := os.Lstat(entry); err == nil {
			break
		}
		select {
		case <-settled:
		case <-ctx.Done():
			t.Fatal("the write-back did not resume when the folder answered")
		}
	}
	if kept, err := os.ReadFile(entry); err != nil || !bytes.Equal(kept, body) {
		t.Fatalf("the archive entry is not the download: %v", err)
	}
}
