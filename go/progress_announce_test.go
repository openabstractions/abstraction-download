package download

import (
	"context"
	"testing"

	job "github.com/openabstractions/abstraction-job/go"
)

// heldSource writes the artifact up to at, then sends nothing until release
// closes, then writes the rest.
type heldSource struct {
	body    []byte
	at      int64
	reached chan struct{}
	release chan struct{}
}

func (*heldSource) Schemes() []string          { return []string{"http"} }
func (*heldSource) Capabilities() []Capability { return []Capability{CapResume} }
func (s *heldSource) Fetch(ctx context.Context, req Request) (Result, error) {
	written := int64(0)
	if req.From < s.at {
		n, err := req.Out.Write(s.body[req.From:s.at])
		written += int64(n)
		if err != nil {
			return Result{Written: written}, err
		}
	}
	close(s.reached)
	select {
	case <-ctx.Done():
		return Result{Written: written}, ctx.Err()
	case <-s.release:
	}
	n, err := req.Out.Write(s.body[max(req.From, s.at):])
	written += int64(n)
	return Result{Written: written, Total: int64(len(s.body))}, err
}

// A single stream that is still moving announces its progress through the
// job store's change events, which the account inventory observe follows:
// with the runner's own checkpoint cadence, bytes past PersistEvery reach the
// record before the transfer ends.
func TestAMovingStreamAnnouncesItsProgressBeforeItEnds(t *testing.T) {
	root := t.TempDir()
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(store, "test-runner")
	r.Connections = 1
	body, digest := payload(t, int(r.PersistEvery)*2)
	source := &heldSource{body: body, at: r.PersistEvery + 1, reached: make(chan struct{}), release: make(chan struct{})}
	r.Fetchers = NewFetchers(source)
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "http", Locator: "http://127.0.0.1/fixture"})

	changes := job.WatchChanges(store)
	defer changes.Close()
	ran := make(chan error, 1)
	go func() { ran <- r.Run(t.Context(), id) }()
	select {
	case <-source.reached:
	case err := <-ran:
		t.Fatalf("the transfer ended before the source held: %v", err)
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	for {
		rec, err := store.Load(id)
		if err != nil {
			t.Fatal(err)
		}
		if rec.Progress.Done >= r.PersistEvery {
			break
		}
		select {
		case <-changes.Changes():
		case err := <-ran:
			t.Fatalf("the transfer ended before its progress was announced: %v", err)
		case <-t.Context().Done():
			t.Fatalf("a held stream past PersistEvery announced only %d bytes", rec.Progress.Done)
		}
	}
	close(source.release)
	if err := <-ran; err != nil {
		t.Fatal(err)
	}
}
