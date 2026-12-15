package download

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// A delivery that copies for several lease lengths renews the lease while the
// copy reports progress, and the job ends transferred under its first claim.
// The store's clock moves only after the keeper renewed at the current time,
// so the copy spans four lease lengths of store time on any machine load.
func TestAFinishLongerThanTheLeaseCompletes(t *testing.T) {
	body, digest := payload(t, 1<<20)
	r, store, root := newRunner(t)
	r.LeaseTTL = 150 * time.Millisecond
	var offset atomic.Int64
	start := time.Now()
	now := func() time.Time { return start.Add(time.Duration(offset.Load())) }
	store.(*job.FileStore).UseClock(now)
	// Every byte is on disk and proven, so the run goes straight to the
	// whole-file check and the delivery.
	id := submit(t, store, root, digest, int64(len(body)), Source{Scheme: "http", Locator: "http://127.0.0.1:9/a.bin"})
	if err := os.WriteFile(partialOf(t, store, id), body, 0o644); err != nil {
		t.Fatal(err)
	}
	held, err := store.Claim(id, "earlier", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(id, held.Lease.Epoch, func(rr *job.Record) error {
		rr.Progress.Done = int64(len(body))
		return setCheckpoint(rr, Checkpoint{VerifiedPrefix: int64(len(body))})
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Release(id, held.Lease.Epoch); err != nil {
		t.Fatal(err)
	}

	savedRename, savedCopy := renameFile, deliveryCopy
	t.Cleanup(func() { renameFile, deliveryCopy = savedRename, savedCopy })
	renameFile = func(string, string) error { return errors.New("invalid cross-device link") }
	deliveryCopy = func(ctx context.Context, dst io.Writer, src io.Reader, total int64, report func(done, total int64)) (int64, error) {
		for i := 0; i < 20; i++ {
			offset.Add(int64(r.LeaseTTL / 5))
			want := job.At(now().Add(r.LeaseTTL)).Time
			for {
				rec, err := store.Load(id)
				if err != nil {
					return 0, err
				}
				if !rec.Lease.ExpiresAt.Before(want) {
					break
				}
				report(0, total)
				select {
				case <-ctx.Done():
					return 0, ctx.Err()
				case <-time.After(renewEvery(r.LeaseTTL)):
				}
			}
			report(0, total)
		}
		return copyReporting(ctx, dst, src, total, report)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := r.Run(ctx, id); err != nil {
		t.Fatalf("run: %v", err)
	}
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	if rec.State != job.StateTransferred {
		t.Fatalf("state %s, want transferred", rec.State)
	}
	if got, err := os.ReadFile(filepath.Join(root, "final.bin")); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("delivered %d bytes, %v", len(got), err)
	}
}
