package download

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
	job "github.com/openabstractions/abstraction-job/go"
)

// resumeArchive is a download archive holding entry, whose provenance is
// bounds. It continues the bytes a partial already holds, as the archive
// package's FillResume does. With stopAt it writes up to that offset and
// then answers nothing until the copy is stopped. Gone holds nothing.
type resumeArchive struct {
	entry  []byte
	bounds []Bound
	stopAt int64
	gone   bool

	mu      sync.Mutex
	offsets []int64
	stalled chan struct{}
}

func (a *resumeArchive) Fill(context.Context, string, int64, string, func(int64, int64)) (int64, bool) {
	return 0, false
}
func (a *resumeArchive) Keep(string, string, string) {}
func (a *resumeArchive) FillBounded(ctx context.Context, digest string, size int64, partial string, allow func([]Bound) bool, progress func(int64, int64)) (int64, bool, []Bound) {
	return a.FillResume(ctx, digest, size, partial, allow, nil, progress)
}
func (a *resumeArchive) KeepBounded(string, string, string, []Bound) {}

func (a *resumeArchive) FillResume(ctx context.Context, digest string, size int64, partial string, allow func([]Bound) bool, opening func([]Bound) error, progress func(int64, int64)) (int64, bool, []Bound) {
	if a.gone || (allow != nil && !allow(a.bounds)) {
		return 0, false, nil
	}
	if opening != nil && opening(a.bounds) != nil {
		return 0, false, nil
	}
	f, err := os.OpenFile(partial, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return 0, false, nil
	}
	defer f.Close()
	st, _ := f.Stat()
	at := st.Size()
	a.mu.Lock()
	a.offsets = append(a.offsets, at)
	a.mu.Unlock()
	end := int64(len(a.entry))
	if a.stopAt > 0 {
		end = a.stopAt
	}
	for at < end {
		n := min(end-at, 64<<10)
		if _, err := f.WriteAt(a.entry[at:at+n], at); err != nil {
			return 0, false, a.bounds
		}
		at += n
		progress(at, size)
	}
	if end < int64(len(a.entry)) {
		close(a.stalled)
		<-ctx.Done()
		return 0, false, a.bounds
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, false, a.bounds
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil || fmt.Sprintf("sha256:%x", h.Sum(nil)) != digest {
		return 0, false, a.bounds
	}
	return at, true, a.bounds
}

// rangeOrigin serves body, honouring ranges, and keeps each request's Range
// and the bytes it sent. With holdAfter it sends that many bytes and then
// nothing until the request ends.
type rangeOrigin struct {
	body      []byte
	holdAfter int
	mu        sync.Mutex
	ranges    []string
	sent      int
}

func (o *rangeOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	o.ranges = append(o.ranges, r.Header.Get("Range"))
	hold := o.holdAfter
	o.mu.Unlock()
	if hold > 0 {
		w.Header().Set("Content-Length", fmt.Sprint(len(o.body)))
		n, _ := w.Write(o.body[:hold])
		o.count(n)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		return
	}
	cw := &originWriter{ResponseWriter: w, o: o}
	http.ServeContent(cw, r, "model.bin", time.Unix(1, 0), bytes.NewReader(o.body))
}

func (o *rangeOrigin) count(n int) {
	o.mu.Lock()
	o.sent += n
	o.mu.Unlock()
}

func (o *rangeOrigin) seen() ([]string, int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]string(nil), o.ranges...), o.sent
}

type originWriter struct {
	http.ResponseWriter
	o *rangeOrigin
}

func (w *originWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	w.o.count(n)
	return n, err
}

// archiveJob submits a download of body from origin's URL and returns a
// runner over its store with a short persistence interval.
func archiveJob(t *testing.T, body []byte, locator string) (job.Store, string, string) {
	t.Helper()
	root := t.TempDir()
	store, err := job.NewFileStore(filepath.Join(root, "jobs"))
	if err != nil {
		t.Fatal(err)
	}
	final := filepath.Join(root, "out.bin")
	id, err := Submit(store, Spec{
		Artifact: Artifact{Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(body)), Size: int64(len(body))},
		Sources:  []Source{{Scheme: "http", Locator: locator}},
		Sink:     Sink{Final: final},
	})
	if err != nil {
		t.Fatal(err)
	}
	return store, id, final
}

func archiveRunner(store job.Store, a DownloadArchive) *Runner {
	r := NewRunner(store, "runner-"+job.NewID())
	r.Archive = a
	r.PersistInterval = 50 * time.Millisecond
	return r
}

func provenanceOf(t *testing.T, store job.Store, id string) provenanceDoc {
	t.Helper()
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	var doc provenanceDoc
	if raw, ok := rec.Extensions[ProvenanceExtension]; ok {
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
	}
	return doc
}

// stopMidCopy runs id with archive a until a has copied up to its stopAt
// and the record's checkpoint holds that prefix, which is what a reboot then
// keeps; then the run stops.
func stopMidCopy(t *testing.T, store job.Store, id string, a *resumeArchive) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- archiveRunner(store, a).Run(ctx, id) }()
	select {
	case <-a.stalled:
	case <-time.After(10 * time.Second):
		t.Fatal("the archive copy did not reach its stop")
	}
	// Written down within one persistence interval, while the copy is
	// still open: a crash now keeps it [DL-R57].
	deadline := time.Now().Add(5 * time.Second)
	for {
		rec, err := store.Load(id)
		if err != nil {
			t.Fatal(err)
		}
		cp, _ := CheckpointOf(rec)
		if have, _ := cp.Proven(); have.VerifiedPrefix() == a.stopAt {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the copied prefix was not checkpointed during the copy: %+v", cp)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("stopped run: %v", err)
	}
}

// An archive copy interrupted mid-way keeps its prefix in the checkpoint
// while it copies; with the archive gone, the origin is asked only for the
// rest, and the digest over the whole file proves the splice. The record's
// provenance carries the archive entry's bound beside the origin [DL-R57,
// DL-R54].
func TestArchiveCopyInterruptedResumesFromTheOrigin(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 64<<10)
	origin := &rangeOrigin{body: body}
	srv := httptest.NewServer(origin)
	defer srv.Close()
	locator := srv.URL + "/model.bin"
	store, id, final := archiveJob(t, body, locator)
	bound := Bound{Kind: provenance.KindLocator, LocatorSHA256: provenance.LocatorDigest(locator)}
	a := &resumeArchive{entry: body, bounds: []Bound{bound}, stopAt: 384 << 10, stalled: make(chan struct{})}
	stopMidCopy(t, store, id, a)
	if doc := provenanceOf(t, store, id); len(doc.Bounds) != 1 || doc.Bounds[0] != bound {
		t.Fatalf("the archive's bound was not written before its bytes: %+v", doc)
	}

	if err := archiveRunner(store, &resumeArchive{gone: true}).Run(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	ranges, sent := origin.seen()
	if len(ranges) != 1 || ranges[0] != fmt.Sprintf("bytes=%d-", a.stopAt) {
		t.Fatalf("the origin was asked %q, want only the rest from %d", ranges, a.stopAt)
	}
	if sent != len(body)-int(a.stopAt) {
		t.Fatalf("the origin sent %d bytes, want %d", sent, len(body)-int(a.stopAt))
	}
	if got, err := os.ReadFile(final); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("the delivered file differs: %v", err)
	}
	doc := provenanceOf(t, store, id)
	if len(doc.Bounds) != 1 || len(doc.Sources) != 1 || doc.Sources[0] != 0 {
		t.Fatalf("provenance %+v, want the archive's bound and the origin", doc)
	}
}

// The same interruption continues from the archive when it answers again,
// from the prefix it left, and the origin is never asked [DL-R57].
func TestArchiveCopyInterruptedResumesFromTheArchive(t *testing.T) {
	body := bytes.Repeat([]byte("fedcba9876543210"), 64<<10)
	origin := &rangeOrigin{body: body}
	srv := httptest.NewServer(origin)
	defer srv.Close()
	store, id, final := archiveJob(t, body, srv.URL+"/model.bin")
	a := &resumeArchive{entry: body, stopAt: 512 << 10, stalled: make(chan struct{})}
	stopMidCopy(t, store, id, a)

	again := &resumeArchive{entry: body}
	if err := archiveRunner(store, again).Run(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if len(again.offsets) != 1 || again.offsets[0] != a.stopAt {
		t.Fatalf("the archive continued from %v, want %d", again.offsets, a.stopAt)
	}
	if ranges, _ := origin.seen(); len(ranges) != 0 {
		t.Fatalf("the origin was asked %q", ranges)
	}
	if got, err := os.ReadFile(final); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("the delivered file differs: %v", err)
	}
}

// Bytes the origin proved before it went quiet are continued by the
// archive at that offset [DL-R57].
func TestSourcePrefixContinuesFromTheArchive(t *testing.T) {
	body := bytes.Repeat([]byte("the archive goes"), 64<<10)
	const proved = 256 << 10
	origin := &rangeOrigin{body: body, holdAfter: proved}
	srv := httptest.NewServer(origin)
	defer srv.Close()
	store, id, final := archiveJob(t, body, srv.URL+"/model.bin")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- archiveRunner(store, &resumeArchive{gone: true}).Run(ctx, id) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		rec, _ := store.Load(id)
		cp, _ := CheckpointOf(rec)
		if have, _ := cp.Proven(); have.VerifiedPrefix() == proved {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the origin's prefix was not checkpointed")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done

	a := &resumeArchive{entry: body}
	if err := archiveRunner(store, a).Run(context.Background(), id); err != nil {
		t.Fatal(err)
	}
	if len(a.offsets) != 1 || a.offsets[0] != proved {
		t.Fatalf("the archive started at %v, want %d", a.offsets, proved)
	}
	if ranges, _ := origin.seen(); len(ranges) != 1 {
		t.Fatalf("the origin was asked again: %q", ranges)
	}
	if got, err := os.ReadFile(final); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("the delivered file differs: %v", err)
	}
}

// An archive prefix whose bytes are wrong fails the digest once the origin
// finishes, as a resumed mismatch: the job is not ended, and the next run
// starts from zero [DL-R40, DL-R57].
func TestWrongArchivePrefixRestartsFromZero(t *testing.T) {
	body := bytes.Repeat([]byte("right bytes here"), 64<<10)
	wrong := bytes.Clone(body)
	wrong[1000] ^= 0xff
	origin := &rangeOrigin{body: body}
	srv := httptest.NewServer(origin)
	defer srv.Close()
	store, id, _ := archiveJob(t, body, srv.URL+"/model.bin")
	a := &resumeArchive{entry: wrong, stopAt: 256 << 10, stalled: make(chan struct{})}
	stopMidCopy(t, store, id, a)

	err := archiveRunner(store, &resumeArchive{gone: true}).Run(context.Background(), id)
	if !errors.Is(err, ErrResumedMismatch) || Permanent(err) {
		t.Fatalf("a wrong archive prefix ended %v, want a retryable resumed mismatch", err)
	}
	rec, _ := store.Load(id)
	cp, _ := CheckpointOf(rec)
	if have, _ := cp.Proven(); have.Total() != 0 || rec.State == job.StateFailed {
		t.Fatalf("the refused prefix was kept: %+v %s", cp, rec.State)
	}
}
