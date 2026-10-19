package archive

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
)

// m-2 (DL-R62): Copy to archive of a file whose download source is unknown
// hashes the entry already there and writes nothing. An entry that is gone
// by the time it is read is never made from the PC's copy, whose provenance
// would then read as open.
func TestKeepCopyOfAnUnknownSourceWritesNoEntry(t *testing.T) {
	folder := fixture(t)
	data := []byte("model bytes whose download source is unknown")
	w := wantOf(data)
	putEntry(t, folder, w.SHA256, data)
	got, err := KeepCopy(t.Context(), chosenSource(t, data), w.SHA256, w.Bytes, false)
	if err != nil || got.State != KeptInArchive {
		t.Fatalf("the entry already there was not verified in place: %+v, %v", got, err)
	}

	gone := []byte("other model bytes whose download source is unknown")
	g := wantOf(gone)
	entry := putEntry(t, folder, g.SHA256, gone)
	oldOpen := archiveMemberOpen
	t.Cleanup(func() { archiveMemberOpen = oldOpen })
	var once sync.Once
	archiveMemberOpen = func(ctx context.Context, folder, relative string, read bool) (*restoreFile, error) {
		if read && relative == "sha256/"+g.SHA256 {
			once.Do(func() { os.Remove(entry) })
		}
		return oldOpen(ctx, folder, relative, read)
	}
	got, err = KeepCopy(t.Context(), chosenSource(t, gone), g.SHA256, g.Bytes, false)
	if err != nil || got.State != KeptAbsent {
		t.Fatalf("copy over an entry that went: %+v, %v", got, err)
	}
	if _, err := os.Lstat(entry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a copy of unknown source made the archive entry: %v", err)
	}
}

// endsAtCall is a context whose Err reports its deadline from call number
// at onward, and counts every call.
type endsAtCall struct {
	context.Context
	calls *atomic.Int64
	at    int64
}

func (c endsAtCall) Err() error {
	if c.calls.Add(1) >= c.at {
		return context.DeadlineExceeded
	}
	return c.Context.Err()
}

// m-2: a removal whose deadline passes just after the full hash gets an
// error and no proof, never a nil proof that the removal would call under
// the catalogue lock.
func TestProveKeptAnswersAnErrorWhenItsDeadlinePassesAfterTheHash(t *testing.T) {
	folder := fixture(t)
	data := []byte("model bytes whose removal deadline passes after the hash")
	w := wantOf(data)
	putEntry(t, folder, w.SHA256, data)
	var calls atomic.Int64
	if _, err := ProveKept(endsAtCall{t.Context(), &calls, 1 << 62}, w.SHA256, w.Bytes); err != nil {
		t.Fatal(err)
	}
	last := calls.Load()
	if last == 0 {
		t.Fatal("ProveKept never read its context")
	}
	// The deadline passes at the last look, after the hash succeeded.
	calls.Store(0)
	same, err := ProveKept(endsAtCall{t.Context(), &calls, last}, w.SHA256, w.Bytes)
	if err == nil {
		t.Fatalf("ProveKept answered a proof (nil: %v) after its deadline passed", same == nil)
	}
}
