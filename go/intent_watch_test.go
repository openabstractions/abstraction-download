package download

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// errUnreadable is the read failure the tests below inject.
var errUnreadable = errors.New("record unreadable")

// unreadableStore fails Load once told to, and keeps the store's change
// events.
type unreadableStore struct {
	job.Store
	failing *atomic.Bool
}

func (s unreadableStore) Load(id string) (*job.Record, error) {
	if s.failing.Load() {
		return nil, errUnreadable
	}
	return s.Store.Load(id)
}

func (s unreadableStore) WatchChanges() *job.StoreChanges { return job.WatchChanges(s.Store) }

func heldJob(t *testing.T, owner string, ttl time.Duration) (*job.FileStore, string, *job.Record) {
	t.Helper()
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	source := mirrored(t, t.TempDir(), []byte("the bytes a successor copies"))
	id, err := Submit(store, Spec{Sources: []Source{source}, Sink: Sink{Final: t.TempDir() + "/out.bin"}})
	if err != nil {
		t.Fatal(err)
	}
	held, err := store.Claim(id, owner, ttl)
	if err != nil {
		t.Fatal(err)
	}
	return store, id, held
}

// A pause reaches a running download on the store's change event. The lease
// expires in a minute and the safety signal comes every minute, so an
// arrival inside ten seconds is the event's.
func TestRunIntentArrivesOnTheStoresChangeEvent(t *testing.T) {
	store, id, held := heldJob(t, "worker@host:1", time.Minute)
	r := NewRunner(store, "worker@host:1")
	asked := make(chan job.Want, 1)
	finish := r.watchRunIntent(t.Context(), id, held.Lease.Epoch, func(w job.Want) { asked <- w }, func() {})
	defer finish()

	start := time.Now()
	if _, err := store.SetIntent(id, job.WantPause, "a-person"); err != nil {
		t.Fatal(err)
	}
	select {
	case w := <-asked:
		if w != job.WantPause {
			t.Fatalf("intent %s, want pause", w)
		}
	case <-t.Context().Done():
		t.Fatal("the pause never reached the run")
	}
	took := time.Since(start)
	t.Logf("pause reached the run after %s", took)
	if took >= 10*time.Second {
		t.Fatalf("the pause arrived after %s, at a timer rather than the write", took)
	}
	if err := finish(); err != nil {
		t.Fatal(err)
	}
}

// readsOnceStore answers its first Load, tells read, and fails every later
// one.
type readsOnceStore struct {
	job.Store
	read chan struct{}
	once *sync.Once
}

func (s readsOnceStore) Load(id string) (*job.Record, error) {
	failing := true
	s.once.Do(func() { failing = false })
	if failing {
		return nil, errUnreadable
	}
	defer close(s.read)
	return s.Store.Load(id)
}

func (s readsOnceStore) WatchChanges() *job.StoreChanges { return job.WatchChanges(s.Store) }

// A record the run can no longer read stops the run once its lease's known
// expiry passes, and the reason is the run's error. A read that fails before
// then waits for the next change.
func TestRunIntentReadFailureStopsTheRun(t *testing.T) {
	const ttl = 3 * time.Second
	store, id, held := heldJob(t, "worker@host:1", ttl)
	read := make(chan struct{})
	r := NewRunner(readsOnceStore{store, read, new(sync.Once)}, "worker@host:1")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	finish := r.watchRunIntent(ctx, id, held.Lease.Epoch, func(job.Want) { t.Error("an intent was reported") }, cancel)
	defer finish()
	<-read

	// The failed read after this write leaves the run going; the lease's
	// expiry timer then finds the record still unreadable.
	if _, err := store.Renew(id, held.Lease.Epoch, ttl); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ctx.Done():
	case <-t.Context().Done():
		t.Fatal("the run kept going over a record it cannot read")
	}
	if now := time.Now(); now.Before(held.Lease.ExpiresAt.Time) {
		t.Fatal("the run stopped before its lease's known expiry", now, held.Lease.ExpiresAt.Time)
	}
	if err := finish(); !errors.Is(err, errUnreadable) {
		t.Fatalf("finish = %v, want the read failure", err)
	}
}

// A resumed download waiting out another owner's lease gives up when it
// cannot read the record, and the person's Deliver returns why.
func TestResumeWaitGivesUpToDeliver(t *testing.T) {
	store, id, _ := heldJob(t, "killed@host:1", time.Minute)
	var failing atomic.Bool
	r := NewRunner(unreadableStore{store, &failing}, "second-run@host:2")
	svc := NewClient(r).(*client)
	svc.begin(id, Spec{})
	if !svc.working(id) {
		t.Fatal("no worker waits for the lease")
	}

	delivered := make(chan error, 1)
	go func() {
		_, err := svc.Deliver(t.Context(), id)
		delivered <- err
	}()
	failing.Store(true)
	// The other owner's renewal wakes the waiting worker, which cannot read
	// the record any more.
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Renew(id, rec.Lease.Epoch, time.Minute); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-delivered:
		if !errors.Is(err, errUnreadable) {
			t.Fatalf("Deliver = %v, want the worker's read failure", err)
		}
	case <-t.Context().Done():
		t.Fatal("Deliver kept waiting after the worker gave up")
	}
}

// A resumed download claims the dead owner's job at the lease's expiry, on
// its one timer.
func TestResumeWaitClaimsAtTheLeaseExpiry(t *testing.T) {
	const ttl = 300 * time.Millisecond
	store, id, held := heldJob(t, "killed@host:1", ttl)
	r := NewRunner(store, "second-run@host:2")
	svc := NewClient(r).(*client)
	changes := job.WatchChanges(store)
	defer changes.Close()
	svc.begin(id, Spec{})
	for {
		rec, err := store.Load(id)
		if err != nil {
			t.Fatal(err)
		}
		if rec.Lease.Epoch > held.Lease.Epoch {
			if rec.Lease.Owner != "second-run@host:2" && rec.Lease.Owner != "" {
				t.Fatalf("claimed by %q", rec.Lease.Owner)
			}
			if lapsed := time.Since(held.Lease.ExpiresAt.Time); lapsed >= 10*time.Second {
				t.Fatalf("claimed %s after the lease lapsed", lapsed)
			}
			break
		}
		select {
		case <-changes.Changes():
		case <-t.Context().Done():
			t.Fatal("the dead owner's job was never claimed")
		}
	}
	// The worker ends with the run it started; its files go with the test.
	svc.mu.Lock()
	stop := svc.stopped[id]
	svc.mu.Unlock()
	select {
	case <-stop.done:
		if stop.err != nil {
			t.Fatal(stop.err)
		}
	case <-t.Context().Done():
		t.Fatal("the worker never ended")
	}
}

// The watch judges the lease on the store's clock. A store whose clock runs
// an hour behind the wall clock holds a lease the wall clock calls lapsed,
// and the run hears its pause; once the store's clock passes the expiry, the
// watch fences the run.
func TestRunIntentJudgesTheLeaseOnTheStoresClock(t *testing.T) {
	store, err := job.NewFileStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var offset atomic.Int64
	start := time.Now().Add(-time.Hour)
	store.UseClock(func() time.Time { return start.Add(time.Duration(offset.Load())) })
	source := mirrored(t, t.TempDir(), []byte("bytes"))
	id, err := Submit(store, Spec{Sources: []Source{source}, Sink: Sink{Final: t.TempDir() + "/out.bin"}})
	if err != nil {
		t.Fatal(err)
	}
	held, err := store.Claim(id, "worker@host:1", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	r := NewRunner(store, "worker@host:1")

	asked := make(chan job.Want, 1)
	finish := r.watchRunIntent(t.Context(), id, held.Lease.Epoch, func(w job.Want) { asked <- w }, func() {})
	if _, err := store.SetIntent(id, job.WantPause, "a-person"); err != nil {
		t.Fatal(err)
	}
	select {
	case w := <-asked:
		if w != job.WantPause {
			t.Fatalf("intent %s, want pause", w)
		}
	case <-t.Context().Done():
		t.Fatal("the pause did not reach the run")
	}
	if err := finish(); err != nil {
		t.Fatalf("a lease the store holds was fenced: %v", err)
	}

	offset.Store(int64(2 * time.Minute))
	cancelled := make(chan struct{})
	finish = r.watchRunIntent(t.Context(), id, held.Lease.Epoch, func(job.Want) {}, func() { close(cancelled) })
	select {
	case <-cancelled:
	case <-t.Context().Done():
		t.Fatal("a lease lapsed on the store's clock was not fenced")
	}
	if err := finish(); !errors.Is(err, job.ErrLeaseExpiry) {
		t.Fatalf("fence %v, want lease expiry", err)
	}
}
