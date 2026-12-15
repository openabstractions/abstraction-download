package download

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// goneFetcher refuses forever, as a 404 does, without a network.
type goneFetcher struct{}

func (goneFetcher) Schemes() []string          { return []string{"gone"} }
func (goneFetcher) Capabilities() []Capability { return nil }
func (goneFetcher) Fetch(context.Context, Request) (Result, error) {
	return Result{}, forever("gone")
}

// heldStore holds the first Release, the worker's last write after its outcome,
// until proceed closes. With onOutcome set, the first read of a record in that
// state after the release was entered is held until onOutcome returns.
type heldStore struct {
	*job.FileStore
	entered   chan struct{}
	proceed   chan struct{}
	releasing *sync.Once
	outcome   job.State
	onOutcome func()
	reading   *sync.Once
}

func newHeldStore(t *testing.T, root string) heldStore {
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	return heldStore{FileStore: store, entered: make(chan struct{}), proceed: make(chan struct{}),
		releasing: &sync.Once{}, reading: &sync.Once{}}
}

func (s heldStore) Release(id string, epoch int64) error {
	first := false
	s.releasing.Do(func() { first = true; close(s.entered) })
	if first {
		<-s.proceed
	}
	return s.FileStore.Release(id, epoch)
}

func (s heldStore) Load(id string) (*job.Record, error) {
	rec, err := s.FileStore.Load(id)
	if err == nil && s.onOutcome != nil && rec.State == s.outcome {
		select {
		case <-s.entered:
			s.reading.Do(s.onOutcome)
		default:
		}
	}
	return rec, err
}

func goneSpec(root string) Spec {
	return Spec{Sources: []Source{{Scheme: "gone", Locator: "gone://example/p.bin"}}, Sink: Sink{Final: filepath.Join(root, "p.bin")}}
}

// Wait answers an outcome this client's worker wrote once the worker has made
// its last write to the job's folder, the lease's release. Before, it answered
// at the failed record while that release was still to come, and a caller that
// removed the folder raced it (public run 51219802686: "jobs: directory not
// empty" in TempDir's cleanup).
func TestWaitAnswersAfterItsOwnWorkersLastWrite(t *testing.T) {
	root := t.TempDir()
	held := newHeldStore(t, root)
	r := NewRunner(held, "test-runner")
	r.Fetchers = NewFetchers(goneFetcher{})
	waits := make(chan struct{}, 1)
	c := NewClient(r, WithExecution(ExecuteHere)).(*client)
	c.deliverWaits = func(string) { waits <- struct{}{} }
	h, err := c.Submit(goneSpec(root))
	if err != nil {
		t.Fatal(err)
	}
	returned := make(chan error, 1)
	go func() {
		_, err := h.Wait(context.Background())
		returned <- err
	}()
	select {
	case err := <-returned:
		close(held.proceed)
		t.Fatalf("Wait returned (%v) while the worker's release was still to be written", err)
	case <-waits:
	}
	close(held.proceed)
	if err := <-returned; !Permanent(err) {
		t.Fatalf("Wait returned %v; the source refused forever", err)
	}
}

// A caller whose time ends while the worker still releases its lease gets the
// outcome alone: the failure of a failed job, and a delivered job delivered.
func TestAWaitWhoseTimeEndsAnswersTheOutcomeAlone(t *testing.T) {
	t.Run("failed", func(t *testing.T) {
		root := t.TempDir()
		held := newHeldStore(t, root)
		ctx, cancel := context.WithCancel(context.Background())
		held.outcome, held.onOutcome = job.StateFailed, cancel
		r := NewRunner(held, "test-runner")
		r.Fetchers = NewFetchers(goneFetcher{})
		c := NewClient(r, WithExecution(ExecuteHere)).(*client)
		h, err := c.Submit(goneSpec(root))
		if err != nil {
			t.Fatal(err)
		}
		_, err = h.Wait(ctx)
		close(held.proceed)
		if !Permanent(err) || errors.Is(err, context.Canceled) {
			t.Fatalf("Wait returned %v; want the source's refusal alone", err)
		}
		workerEnds(t, c, h.ID())
	})
	t.Run("delivered", func(t *testing.T) {
		body, digest := payload(t, 512)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write(body) }))
		t.Cleanup(srv.Close)
		root := t.TempDir()
		held := newHeldStore(t, root)
		ctx, cancel := context.WithCancel(context.Background())
		held.outcome, held.onOutcome = job.StateTransferred, cancel
		r := NewRunner(held, "test-runner")
		c := NewClient(r, WithExecution(ExecuteHere)).(*client)
		h, err := c.Submit(Spec{
			Artifact: Artifact{Digest: digest, Size: int64(len(body))},
			Sources:  []Source{{Scheme: "http", Locator: srv.URL + "/p.bin"}},
			Sink:     Sink{Final: filepath.Join(root, "p.bin")},
		})
		if err != nil {
			t.Fatal(err)
		}
		rec, err := h.Wait(ctx)
		close(held.proceed)
		if err != nil {
			t.Fatalf("Wait returned %v for a delivered job", err)
		}
		if rec.State != job.StateComplete {
			t.Fatalf("Wait answered %s; the delivery was taken", rec.State)
		}
		workerEnds(t, c, h.ID())
	})
}

// workerEnds waits for this client's worker of id to end, so the job's folder
// is nobody's before the test removes it.
func workerEnds(t *testing.T, c *client, id string) {
	t.Helper()
	c.mu.Lock()
	stop := c.stopped[id]
	c.mu.Unlock()
	if stop != nil {
		<-stop.done
	}
}

// claimsHeld holds this runner's claims once the test closes the gate, so the
// worker of this client cannot start an attempt of its own.
type claimsHeld struct {
	*job.FileStore
	owner string
	shut  *atomic.Bool
	gate  chan struct{}
}

func (s claimsHeld) Claim(id, owner string, ttl time.Duration) (*job.Record, error) {
	if owner == s.owner && s.shut.Load() {
		<-s.gate
	}
	return s.FileStore.Claim(id, owner, ttl)
}

// Another executor's failure, written while this client's worker waits its
// turn for the lease, is answered at once: this worker wrote no outcome.
func TestAnotherExecutorsFailureIsAnsweredAtOnce(t *testing.T) {
	root := t.TempDir()
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	spec := goneSpec(root)
	id, err := Submit(store, spec)
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.Claim(id, "other-executor", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	held := claimsHeld{FileStore: store, owner: "test-runner", shut: &atomic.Bool{}, gate: make(chan struct{})}
	r := NewRunner(held, "test-runner")
	r.Fetchers = NewFetchers(goneFetcher{})
	c := NewClient(r, WithExecution(ExecuteHere)).(*client)
	h, err := c.Submit(spec)
	if err != nil {
		t.Fatal(err)
	}
	if h.ID() != id {
		t.Fatalf("the repeated request made job %s beside %s", h.ID(), id)
	}
	// The other executor fails and lets go; this worker may not claim after it.
	if _, err := store.Update(id, b.Lease.Epoch, func(rr *job.Record) error {
		return setFailure(rr, errors.New("the other executor's attempt failed"))
	}); err != nil {
		t.Fatal(err)
	}
	held.shut.Store(true)
	if err := store.Release(id, b.Lease.Epoch); err != nil {
		t.Fatal(err)
	}
	_, err = h.Wait(t.Context())
	close(held.gate)
	workerEnds(t, c, id)
	if err == nil || err.Error() != "the other executor's attempt failed" {
		t.Fatalf("Wait returned %v; want the other executor's failure", err)
	}
}

// A cancel asked from elsewhere while this client's worker downloads is
// answered as the cancel the worker writes.
func TestACancelFromElsewhereIsAnswered(t *testing.T) {
	root := t.TempDir()
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(store, "test-runner")
	// The keeper reads the cancel at its renewals, three a lease.
	r.LeaseTTL = 3 * time.Second
	fetching := &heldFetcher{entered: make(chan struct{}, 8), release: make(chan struct{})}
	t.Cleanup(func() { close(fetching.release) })
	r.Fetchers = NewFetchers(fetching)
	c := NewClient(r, WithExecution(ExecuteHere)).(*client)
	h, err := c.Submit(Spec{
		Sources: []Source{{Scheme: "held", Locator: "held://example/x.bin"}}, Sink: Sink{Final: filepath.Join(root, "x.bin")}})
	if err != nil {
		t.Fatal(err)
	}
	<-fetching.entered
	if err := job.Open(store, h.ID(), "another-program").Cancel(); err != nil {
		t.Fatal(err)
	}
	rec, err := h.Wait(t.Context())
	workerEnds(t, c, h.ID())
	if err != nil || rec.State != job.StateCancelled {
		t.Fatalf("Wait answered %v, %v; want the cancel", rec, err)
	}
}
