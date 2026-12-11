package download

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/openabstractions/abstraction-identity/fileid"
	job "github.com/openabstractions/abstraction-job/go"
)

// A range is written at its own offset into a file that other ranges share. A
// server that answers 206 with the right Content-Range and a longer body than
// the range it named writes past the range's end, over bytes a neighbour may
// already have proven. The record still says they are proven.
func TestARangeOverflowMustNotTouchItsNeighbour(t *testing.T) {
	const size = 4096
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-%d/%d", size-1, 2*size))
		w.WriteHeader(http.StatusPartialContent)
		w.Write(bytes.Repeat([]byte{'A'}, 2*size))
	}))
	t.Cleanup(srv.Close)

	f, err := os.CreateTemp(t.TempDir(), "chunk")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	neighbour := bytes.Repeat([]byte{'B'}, size)
	if _, err := f.WriteAt(neighbour, size); err != nil {
		t.Fatal(err)
	}

	err = HTTP{}.FetchRange(context.Background(), RangeRequest{
		Source: Source{Scheme: "https", Locator: srv.URL},
		Range:  job.Range{Start: 0, End: size},
		Out:    f,
	})
	if err == nil {
		t.Fatal("a body longer than the range was accepted")
	}
	got := make([]byte, size)
	if _, err := f.ReadAt(got, size); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, neighbour) {
		t.Fatalf("the overflow overwrote the neighbouring range: %q...", got[:8])
	}
}

// A published plan is taken on trust, and nothing bounds it. gridPlan caps
// itself at maxRanges; a source can publish a million cuts and each one is a
// request, a Sync and a record rewrite.
func TestPublishedPlanIsBounded(t *testing.T) {
	const size = 64 << 20
	var b strings.Builder
	for at := int64(1); at < size; at += 16 {
		if b.Len() > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatInt(at, 10))
	}
	src := Source{Attrs: map[string]string{BoundariesAttr: b.String()}}
	p, ok := publishedPlan(src, size)
	if ok && len(p.cuts) > maxRanges {
		t.Fatalf("accepted a plan of %d ranges; gridPlan refuses to make more than %d", len(p.cuts)+1, maxRanges)
	}
}

// The partial is opened without truncation, so a tail past the artifact's end
// — a predecessor's overflow, a stale file — survives every range and is hashed
// with the rest. The whole download is then thrown away for bytes nothing asked
// for.
func TestAStaleTailPastTheArtifactIsNotFatal(t *testing.T) {
	body, digest := payload(t, minParallel+7)
	srv := newParallelServer(t, body)
	r, store, id := parallelJob(t, body, digest, srv.URL+"/blob.bin")

	partial := partialOf(t, store, id)
	if err := os.MkdirAll(filepath.Dir(partial), 0o755); err != nil {
		t.Fatal(err)
	}
	stale := append(append([]byte(nil), body...), bytes.Repeat([]byte{'x'}, 1000)...)
	if err := os.WriteFile(partial, stale, 0o644); err != nil {
		t.Fatal(err)
	}

	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("a stale tail cost the whole download: %v", err)
	}
	got, err := os.ReadFile(finalOf(t, store, id))
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(body) {
		t.Fatalf("delivered %d bytes for a %d byte artifact", len(got), len(body))
	}
}

// One source failing one range ends the run. The single-stream path tries the
// next source; a parallel run fails, releases, and the next sweep claims it and
// picks the same source again, forever.
func TestAFailingRangeTriesTheNextSource(t *testing.T) {
	body, digest := payload(t, minParallel+7)
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") == "bytes=0-0" {
			http.ServeContent(w, r, "blob.bin", time.Unix(0, 0), bytes.NewReader(body))
			return
		}
		http.Error(w, "not now", http.StatusServiceUnavailable)
	}))
	t.Cleanup(bad.Close)
	good := newParallelServer(t, body)

	r, store, root := newRunner(t)
	r.Connections = 4
	id, err := Submit(store, Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources: []Source{
			{Scheme: "https", Locator: bad.URL + "/blob.bin", Priority: 0},
			{Scheme: "https", Locator: good.URL + "/blob.bin", Priority: 1},
		},
		Sink: Sink{Final: filepath.Join(root, "final.bin")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("a second source was available and never tried: %v", err)
	}
	if len(good.ranges()) == 0 {
		t.Fatal("the second source was never asked")
	}
}

// slowStore holds a checkpoint until the keeper has renewed twice after pause.
// The backing lease lasts long enough for hosted filesystem scheduling; the
// runner's shorter TTL controls renewal cadence for this lock-order regression.
type slowStore struct {
	*job.FileStore
	once     sync.Once
	paused   chan struct{}
	renewed  chan struct{}
	finished chan error
}

func (s *slowStore) Claim(id, owner string, _ time.Duration) (*job.Record, error) {
	return s.FileStore.Claim(id, owner, 30*time.Second)
}

func (s *slowStore) Renew(id string, epoch int64, _ time.Duration) (*job.Record, error) {
	rec, err := s.FileStore.Renew(id, epoch, 30*time.Second)
	if err == nil {
		select {
		case <-s.paused:
			if rec.Wants() == job.WantPause {
				select {
				case s.renewed <- struct{}{}:
				default:
				}
			}
		default:
		}
	}
	return rec, err
}

func (s *slowStore) Update(id string, epoch int64, mutate func(*job.Record) error) (*job.Record, error) {
	rec, err := s.FileStore.Update(id, epoch, mutate)
	if err != nil {
		return rec, err
	}
	s.once.Do(func() {
		if _, err = s.FileStore.SetIntent(id, job.WantPause, "ui"); err != nil {
			s.finished <- err
			return
		}
		close(s.paused)
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		for i := 0; i < 2; i++ {
			select {
			case <-s.renewed:
			case <-timer.C:
				err = errors.New("keeper did not renew twice while paused checkpoint remained held")
				s.finished <- err
				return
			}
		}
		s.finished <- nil
	})
	return rec, err
}

// The keeper reads intent through a callback that takes the progress mutex,
// and proved holds that mutex across a Sync and a record write. A pause pressed
// while one range is being recorded slowly parks the keeper in the callback: it
// renews nothing until proved lets go, and the lease lapses under an owner that
// is alive, working, and about to honour the pause.
func TestAPauseDuringASlowCheckpointMustNotCostTheLease(t *testing.T) {
	body, digest := payload(t, minParallel+7)
	srv := newParallelServer(t, body)

	root := t.TempDir()
	fs, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := &slowStore{FileStore: fs, paused: make(chan struct{}), renewed: make(chan struct{}, 2), finished: make(chan error, 1)}
	r := NewRunner(store, "test-runner")
	r.Connections = 4
	r.LeaseTTL = 300 * time.Millisecond
	id, err := Submit(store, Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources:  []Source{{Scheme: "https", Locator: srv.URL + "/blob.bin"}},
		Sink:     Sink{Final: filepath.Join(root, "final.bin")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("a pause during a held checkpoint ended as: %v", err)
	}
	select {
	case err := <-store.finished:
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatal("the run did not exercise the held checkpoint")
	}
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	if rec.State != job.StatePending || rec.Lease.Owner != "" {
		t.Fatalf("after an honoured pause the record is %s, held by %q", rec.State, rec.Lease.Owner)
	}
}

// fencingStore refuses every renewal after the first, which is what a store
// says to an owner whose epoch has moved on.
type fencingStore struct {
	*job.FileStore
	renewals atomic.Int32
}

func (s *fencingStore) Renew(id string, epoch int64, ttl time.Duration) (*job.Record, error) {
	if s.renewals.Add(1) > 1 {
		return nil, fmt.Errorf("%w: fenced by the test", job.ErrStaleEpoch)
	}
	return s.FileStore.Renew(id, epoch, ttl)
}

// The fence: a refused renewal must stop every range, and nothing may be
// recorded after it. The file may still grow by the chunk each stream had
// already read — that is the bound, and it is checked.
func TestARefusedRenewalStopsEveryRange(t *testing.T) {
	// The first renewal must land before the lease lapses, so the TTL leaves
	// room for a loaded machine to delay it by a second. The source drips
	// slowly enough that each range is still arriving at the second renewal,
	// the one the store refuses.
	const ttl = 2 * time.Second
	body, digest := payload(t, minParallel+7)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") == "bytes=0-0" {
			http.ServeContent(w, r, "blob.bin", time.Unix(0, 0), bytes.NewReader(body))
			return
		}
		http.ServeContent(w, r, "blob.bin", time.Unix(0, 0), &drip{r: bytes.NewReader(body), every: ttl / 50})
	}))
	t.Cleanup(srv.Close)

	root := t.TempDir()
	fs, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	store := &fencingStore{FileStore: fs}
	r := NewRunner(store, "test-runner")
	r.Connections = 2
	r.LeaseTTL = ttl
	id, err := Submit(store, Spec{
		Artifact: Artifact{Digest: digest, Size: int64(len(body))},
		Sources:  []Source{{Scheme: "https", Locator: srv.URL + "/blob.bin"}},
		Sink:     Sink{Final: filepath.Join(root, "final.bin")},
	})
	if err != nil {
		t.Fatal(err)
	}
	partial := partialOf(t, store, id)

	err = r.Run(context.Background(), id)
	if !errors.Is(err, job.ErrStaleEpoch) {
		t.Fatalf("run ended with %v, not the fence", err)
	}
	at := sizeOf(t, partial)
	time.Sleep(300 * time.Millisecond)
	if after := sizeOf(t, partial); after != at {
		t.Fatalf("the file grew by %d bytes after the run returned fenced", after-at)
	}
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	if rs, _ := rec.CheckpointRanges(); len(rs) != 0 {
		t.Fatalf("a fenced owner recorded %v", rs)
	}
	if at > int64(len(body)) {
		t.Fatalf("file is %d bytes for a %d byte artifact", at, len(body))
	}
}

type drip struct {
	r     *bytes.Reader
	every time.Duration
}

func (tr *drip) Read(p []byte) (int, error) {
	if len(p) > 64<<10 {
		p = p[:64<<10]
	}
	time.Sleep(tr.every)
	return tr.r.Read(p)
}

func (tr *drip) Seek(off int64, whence int) (int64, error) { return tr.r.Seek(off, whence) }

func sizeOf(t *testing.T, path string) int64 {
	t.Helper()
	st, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return st.Size()
}

// Renewal must preserve every checkpoint and pause whose write was acknowledged.
// A transient locality probe refusal happens before publication, so these pure
// fixture edits can be attempted afresh within the invoking test's lifetime.
type renewalFixtureOperation func(string, int64, func() error) error

func TestRenewalErasesConcurrentWrites(t *testing.T) {
	renewalFixtureStress(t, 40, nil)
}

func TestRenewalErasesConcurrentWritesRetriesVolumeProbeRefusal(t *testing.T) {
	for _, wanted := range []string{"update", "pause"} {
		t.Run(wanted, func(t *testing.T) {
			attempts, applied := 0, 0
			renewalFixtureStress(t, 1, func(op string, n int64, apply func() error) error {
				if op == wanted && n == 20 {
					attempts++
					if attempts == 1 {
						return fmt.Errorf("injected before %s: %w", op, &fileid.NotLocalPathError{
							Path: "fixture", Reason: "its volume did not answer in time"})
					}
					applied++
				}
				return apply()
			})
			if attempts != 2 || applied != 1 {
				t.Fatalf("%s: %d attempts, %d actual applications", wanted, attempts, applied)
			}
		})
	}
}

func TestRenewalFixtureStopsOnOtherRefusals(t *testing.T) {
	transient := &fileid.NotLocalPathError{Path: "fixture", Reason: "its volume did not answer in time"}
	for _, tc := range []struct {
		name, operation string
		err             error
		cancel          bool
	}{
		{"permission", "update", os.ErrPermission, false},
		{"network", "update", &fileid.NotLocalPathError{Path: "fixture", Reason: "a network drive"}, false},
		{"untyped lookalike", "update", errors.New(transient.Reason), false},
		{"lease expiry", "update", job.ErrLeaseExpiry, false},
		{"pause permission", "pause", os.ErrPermission, false},
		{"renew permission", "renew", os.ErrPermission, false},
		{"caller expiry", "update", transient, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(renewalFixtureContext(t))
			defer cancel()
			attempts := 0
			renewed := make(chan struct{})
			result := renewalFixtureRound(t, ctx, func(op string, n int64, apply func() error) error {
				if tc.operation == "renew" && op == "update" && n == 1 {
					select {
					case <-renewed:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if op == tc.operation && (n == 20 || op == "renew") {
					attempts++
					if op == "renew" {
						close(renewed)
					}
					if tc.cancel {
						cancel()
					}
					return tc.err
				}
				return apply()
			})
			if attempts != 1 || !errors.Is(result.err, tc.err) || result.final == nil || result.loadErr != nil {
				t.Fatalf("attempts=%d error=%v last acknowledged=%d final=%v load error=%v", attempts, result.err, result.lastAcknowledged, result.final, result.loadErr)
			}
			if tc.cancel && !errors.Is(result.err, context.Canceled) {
				t.Fatalf("caller expiry was lost: %v", result.err)
			}
			if tc.operation == "update" && (result.lastAcknowledged != 19 || result.final.Progress.Done != 19) {
				t.Fatalf("rejected update changed state: last acknowledged=%d final=%d", result.lastAcknowledged, result.final.Progress.Done)
			}
		})
	}
}

func renewalFixtureContext(t *testing.T) context.Context {
	t.Helper()
	ctx := t.Context()
	if deadline, ok := t.Deadline(); ok {
		bounded, cancel := context.WithDeadline(ctx, deadline)
		t.Cleanup(cancel)
		return bounded
	}
	return ctx
}

func renewalFixtureRetry(ctx context.Context, apply func() error, refused *atomic.Int64) error {
	var last error
	for {
		if err := ctx.Err(); err != nil {
			return errors.Join(err, last)
		}
		err := apply()
		if err == nil {
			return nil
		}
		var locality *fileid.NotLocalPathError
		if !errors.As(err, &locality) || locality.Reason != "its volume did not answer in time" {
			return err
		}
		last = err
		refused.Add(1)
		runtime.Gosched()
	}
}

type renewalFixtureResult struct {
	operation           string
	n, lastAcknowledged int64
	pauseAcknowledged   bool
	final               *job.Record
	err, loadErr        error
	transientRefusals   int64
}

func renewalFixtureRound(t *testing.T, caller context.Context, operation renewalFixtureOperation) (result renewalFixtureResult) {
	t.Helper()
	root := t.TempDir()
	store, err := job.NewFileStore(root)
	if err != nil {
		result.operation, result.err = "new store", err
		return
	}
	id, err := Submit(store, Spec{
		Artifact: Artifact{Size: 1},
		Sources:  []Source{{Scheme: "https", Locator: "https://example.invalid/x"}},
		Sink:     Sink{Final: filepath.Join(root, "final.bin")},
	})
	if err != nil {
		result.operation, result.err = "submit", err
		return
	}
	held, err := store.Claim(id, "owner", time.Minute)
	if err != nil {
		result.operation, result.err = "claim", err
		return
	}
	epoch := held.Lease.Epoch
	ctx, cancelFailure := context.WithCancel(caller)
	defer cancelFailure()
	renewCtx, stopRenew := context.WithCancel(ctx)
	var refused atomic.Int64
	var renewErr error
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			err := renewalFixtureRetry(renewCtx, func() error {
				return operation("renew", 0, func() error {
					_, err := store.Renew(id, epoch, time.Minute)
					return err
				})
			}, &refused)
			if err != nil {
				if renewCtx.Err() == nil || !errors.Is(err, renewCtx.Err()) {
					renewErr = err
					cancelFailure()
				}
				return
			}
			select {
			case <-renewCtx.Done():
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	// Every failure returns through this join before the caller reports it.
	defer func() {
		stopRenew()
		wg.Wait()
		if renewErr != nil {
			result.err = errors.Join(result.err, fmt.Errorf("renew: %w", renewErr))
			if result.operation == "" {
				result.operation = "renew"
				result.n = 0
			}
		}
		if err := caller.Err(); err != nil {
			result.err = errors.Join(result.err, err)
			if result.operation == "" {
				result.operation = "caller lifetime"
			}
		}
		result.final, result.loadErr = store.Load(id)
		result.transientRefusals = refused.Load()
	}()
	for n := int64(1); n <= 20; n++ {
		result.operation, result.n = "update", n
		result.err = renewalFixtureRetry(ctx, func() error {
			return operation("update", n, func() error {
				_, err := store.Update(id, epoch, func(rr *job.Record) error {
					rr.Progress.Done = n
					return nil
				})
				return err
			})
		}, &refused)
		if result.err != nil {
			return
		}
		result.lastAcknowledged = n
	}
	result.operation, result.n = "pause", 20
	result.err = renewalFixtureRetry(ctx, func() error {
		return operation("pause", 20, func() error {
			_, err := store.SetIntent(id, job.WantPause, "ui")
			return err
		})
	}, &refused)
	result.pauseAcknowledged = result.err == nil
	if result.err == nil {
		result.operation = ""
	}
	return
}

func renewalFixtureStress(t *testing.T, rounds int, operation renewalFixtureOperation) {
	t.Helper()
	if operation == nil {
		operation = func(_ string, _ int64, apply func() error) error { return apply() }
	}
	ctx := renewalFixtureContext(t)
	lostPause, regressed, refused := 0, 0, int64(0)
	for i := 0; i < rounds; i++ {
		result := renewalFixtureRound(t, ctx, operation)
		refused += result.transientRefusals
		final := "unavailable"
		if result.final != nil {
			final = fmt.Sprintf("done=%d want=%s", result.final.Progress.Done, result.final.Wants())
		}
		if result.err != nil || result.loadErr != nil {
			t.Fatalf("round=%d operation=%s n=%d error=%v last acknowledged=%d pause acknowledged=%t final={%s} load error=%v",
				i+1, result.operation, result.n, result.err, result.lastAcknowledged, result.pauseAcknowledged, final, result.loadErr)
		}
		if result.lastAcknowledged != 20 || !result.pauseAcknowledged || result.final == nil {
			t.Fatalf("round=%d incomplete fixture: last acknowledged=%d pause acknowledged=%t final={%s}",
				i+1, result.lastAcknowledged, result.pauseAcknowledged, final)
		}
		if result.final.Wants() != job.WantPause {
			lostPause++
			t.Errorf("round=%d acknowledged pause erased: last acknowledged=%d final={%s}", i+1, result.lastAcknowledged, final)
		}
		if result.final.Progress.Done != 20 {
			regressed++
			t.Errorf("round=%d acknowledged checkpoint regressed: last acknowledged=%d final={%s}", i+1, result.lastAcknowledged, final)
		}
	}
	t.Logf("%d rounds: pause erased %d times, checkpoint went backwards %d times, %d prepublication volume refusals retried", rounds, lostPause, regressed, refused)
	if lostPause > 0 || regressed > 0 {
		t.Fatalf("a renewal overwrote an acknowledged write: %d pauses lost, %d checkpoints regressed in %d rounds", lostPause, regressed, rounds)
	}
}

// corruptAfterEachRange is the stray writer, standing in for a predecessor
// still holding the file across a share.
//
// It writes through the fetcher rather than from a goroutine watching the file
// grow, because that watcher was a race: it had to notice the partial at full
// size and get its byte in before the hash, and a 1 MiB read buffer closed that
// window on Linux. Every range that returns has already had its bytes written,
// and the hash cannot start until the last one has returned, so a write here is
// ordered after the transfer and before the digest by construction.
type corruptAfterEachRange struct {
	RangeFetcher
	partial string
	byte    byte
}

func (c corruptAfterEachRange) FetchRange(ctx context.Context, req RangeRequest) error {
	if err := c.RangeFetcher.FetchRange(ctx, req); err != nil {
		return err
	}
	f, err := os.OpenFile(c.partial, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("open partial for stray write: %w", err)
	}
	n, writeErr := f.WriteAt([]byte{c.byte}, 0)
	closeErr := f.Close()
	if writeErr != nil {
		return fmt.Errorf("stray write: %w", writeErr)
	}
	if n != 1 {
		return fmt.Errorf("stray write wrote %d bytes, want 1", n)
	}
	if closeErr != nil {
		return fmt.Errorf("close stray writer: %w", closeErr)
	}
	return nil
}

// The file is hashed after the last range, by path, with nothing holding it. If
// the bytes change between the two, the digest catches it and everything is
// thrown away. The parallel path is honest here; this pins that it stays so.
func TestHashIsOverTheFileNotTheStream(t *testing.T) {
	body, _ := payload(t, minParallel+7)
	// Pin the byte that made the old fixture probabilistic: writing a constant
	// '!' did not corrupt an artifact that already began with '!'.
	body[0] = '!'
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256(body))
	srv := newParallelServer(t, body)
	r, store, id := parallelJob(t, body, digest, srv.URL+"/blob.bin")
	partial := partialOf(t, store, id)

	r.Connections = 2
	r.Fetchers = NewFetchers(corruptAfterEachRange{RangeFetcher: HTTP{}, partial: partial, byte: body[0] ^ 0xff})

	err := r.Run(context.Background(), id)
	if !errors.Is(err, ErrDigestMismatch) {
		t.Fatalf("a byte written after the last range was delivered as the artifact: %v", err)
	}
	if _, err := os.Stat(finalOf(t, store, id)); !os.IsNotExist(err) {
		t.Fatal("the final path exists; a refused transfer must deliver nothing")
	}
}
