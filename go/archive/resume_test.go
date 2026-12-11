package archive

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

// stallingEntry answers reads before limit and none from there until block
// closes.
type stallingEntry struct {
	f     entryFile
	limit int64
	block chan struct{}
}

func (e *stallingEntry) ReadAt(p []byte, off int64) (int, error) {
	if off >= e.limit {
		<-e.block
	}
	return e.f.ReadAt(p, off)
}

func (e *stallingEntry) Close() error { return e.f.Close() }

func stallEntriesAt(t *testing.T, limit int64) {
	t.Helper()
	block := make(chan struct{})
	saved := archiveRead
	archiveRead = func(held *restoreFile) entryFile { return &stallingEntry{f: held, limit: limit, block: block} }
	t.Cleanup(func() {
		close(block)
		archiveRead = saved
	})
}

// A resumable fill that stalls part way keeps the bytes it copied for the
// download's sources; the next fill continues them, and a candidate opening
// refuses is not copied (download DL-R57).
func TestFillResumeKeepsAStalledPrefixAndContinuesIt(t *testing.T) {
	folder := fixture(t)
	saved := stallLimit
	stallLimit = 50 * time.Millisecond
	t.Cleanup(func() { stallLimit = saved })
	body := testBytes(6 << 20)
	w := wantOf(body)
	putEntry(t, folder, w.SHA256, body)
	dst := filepath.Join(t.TempDir(), "partial")

	refused := errors.New("refused")
	if _, ok, _ := FillResume(context.Background(), w, dst, nil, func([]provenance.Bound) error { return refused }, nil); ok {
		t.Fatal("a candidate opening refused was copied")
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused candidate wrote %s: %v", dst, err)
	}

	limit := int64(2 * readSize)
	stallEntriesAt(t, limit)
	opened := 0
	if _, ok, _ := FillResume(context.Background(), w, dst, nil, func([]provenance.Bound) error { opened++; return nil }, nil); ok {
		t.Fatal("a stalled archive filled the download")
	}
	st, err := os.Stat(dst)
	if err != nil || st.Size() == 0 || st.Size() > limit || opened != 1 {
		t.Fatalf("the stalled copy kept %v bytes (opened %d): %v", st, opened, err)
	}
	kept, _ := os.ReadFile(dst)
	if !bytes.Equal(kept, body[:len(kept)]) {
		t.Fatal("the kept prefix is not the entry's")
	}

	// A restarted runtime asks the archive again.
	archiveRead = func(held *restoreFile) entryFile { return held }
	rejected.Clear()
	forgetRun()
	n, ok, _ := FillResume(context.Background(), w, dst, nil, nil, nil)
	got, _ := os.ReadFile(dst)
	if !ok || n != int64(len(body)) || !bytes.Equal(got, body) {
		t.Fatalf("the continued fill: %d %v", n, ok)
	}
}

// Differing bytes are still removed: a prefix that cannot be the file is no
// prefix to continue.
func TestFillResumeRemovesDifferingBytes(t *testing.T) {
	folder := fixture(t)
	body := testBytes(3 << 20)
	w := wantOf(body)
	wrong := bytes.Clone(body)
	wrong[100] ^= 0xff
	putEntry(t, folder, w.SHA256, wrong)
	dst := filepath.Join(t.TempDir(), "partial")
	if _, ok, _ := FillResume(context.Background(), w, dst, nil, nil, nil); ok {
		t.Fatal("differing bytes filled the download")
	}
	if _, err := os.Stat(dst); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("differing bytes were kept: %v", err)
	}
}
