package download

import (
	"context"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"
)

// landLog collects the trace of chunks and checkpoints, in the order the
// product decided them, and checks the rule against the product's own times.
type landLog struct {
	interval time.Duration
	mu       sync.Mutex
	events   []landEvent
	onEvent  func(l *landLog, e landEvent)
}

func (l *landLog) add(e landEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
	if l.onEvent != nil {
		l.onEvent(l, e)
	}
}

// count reports how many events of kind the trace holds.
func (l *landLog) count(kind landEventKind) (n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.events {
		if e.kind == kind {
			n++
		}
	}
	return n
}

// broken names the first event that broke the rule, or "" when none did:
//   - one checkpoint runs at a time;
//   - a chunk that lands half an interval or more after the last snapshot,
//     with no checkpoint running, starts one before its range writes again;
//   - a chunk that lands a full interval or more after the snapshot of the
//     checkpoint still running waits for it to end before its range writes
//     again.
func (l *landLog) broken() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var lastSnap time.Time
	if len(l.events) > 0 {
		lastSnap = l.events[0].at
	}
	running := false
	needSnapshot, needEnd := map[int64]bool{}, map[int64]bool{}
	for i, e := range l.events {
		at := "event " + itoa(int64(i)) + ": "
		switch e.kind {
		case landSnapshot:
			if running {
				return at + "a checkpoint started while another ran"
			}
			running, lastSnap = true, e.at
			clear(needSnapshot)
		case landKept:
			running = false
			clear(needEnd)
		case landProved:
			delete(needSnapshot, e.start)
			delete(needEnd, e.start)
		case landWritten:
			if needSnapshot[e.start] {
				return at + "the range at " + itoa(e.start) + " wrote again before its chunk half an interval on started a checkpoint"
			}
			if needEnd[e.start] {
				return at + "the range at " + itoa(e.start) + " wrote again before the checkpoint an interval old ended"
			}
			age := e.at.Sub(lastSnap)
			if !running && age >= l.interval/2 {
				needSnapshot[e.start] = true
			}
			if running && age >= l.interval {
				needEnd[e.start] = true
			}
		}
	}
	return ""
}

func traceLanding(r *Runner, l *landLog) {
	r.landTrace = l.add
}

// Half an interval after the last checkpoint's snapshot the arriving chunk
// starts the next one, and a chunk a full interval on waits for it to end.
func TestAnOverdueChunkIsCheckpointedBeforeItsRangeWritesAgain(t *testing.T) {
	body, digest := payload(t, minParallel)
	srv := &throttledRanges{body: body, rateFor: func(int64) int { return 2 << 20 }}
	server := httptest.NewServer(srv)
	defer server.Close()
	r, store, id := segmentJob(t, body, digest, server.URL+"/blob.bin")
	l := &landLog{interval: r.PersistInterval}
	traceLanding(r, l)
	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("run: %v", err)
	}
	if deliveredDigest(t, store, id) != digest {
		t.Fatal("the delivered file is not the artifact")
	}
	if why := l.broken(); why != "" {
		t.Fatal(why)
	}
}

// A sync that takes longer than an interval holds every range at its first
// chunk a full interval after the snapshot until the checkpoint ends: a slow
// disk costs at most one interval and one chunk a connection, never a run of
// chunks nobody records.
func TestASlowCheckpointHoldsEachRangeAtItsOverdueChunk(t *testing.T) {
	body, digest := payload(t, minParallel)
	srv := &throttledRanges{body: body, rateFor: func(int64) int { return 2 << 20 }}
	server := httptest.NewServer(srv)
	defer server.Close()
	r, store, id := segmentJob(t, body, digest, server.URL+"/blob.bin")

	held, release := make(chan struct{}), make(chan struct{})
	var holdOnce, releaseOnce sync.Once
	r.syncLanded = func(f *os.File) error {
		first := false
		holdOnce.Do(func() { first = true })
		if first {
			close(held)
			<-release
		}
		return f.Sync()
	}

	// The sync is let go once every range writing since the held snapshot has
	// landed an overdue chunk, or once one of them writes again after it.
	var heldAt time.Time
	writing, overdue := map[int64]bool{}, map[int64]bool{}
	l := &landLog{interval: r.PersistInterval}
	l.onEvent = func(l *landLog, e landEvent) {
		if heldAt.IsZero() {
			// The first snapshot that names a range is the one whose sync is held.
			if e.kind == landSnapshot && e.parts > 0 {
				heldAt = e.at
			}
			return
		}
		switch e.kind {
		case landWritten:
			if overdue[e.start] {
				releaseOnce.Do(func() { close(release) })
				return
			}
			writing[e.start] = true
			if e.at.Sub(heldAt) >= l.interval {
				overdue[e.start] = true
			}
		case landProved:
			delete(writing, e.start)
			delete(overdue, e.start)
		}
		if len(writing) > 0 && len(overdue) == len(writing) {
			releaseOnce.Do(func() { close(release) })
		}
	}
	traceLanding(r, l)
	done := make(chan error, 1)
	go func() { done <- r.Run(context.Background(), id) }()
	select {
	case err := <-done:
		t.Fatalf("the run ended (%v) before any checkpoint synced", err)
	case <-held:
	}
	if err := <-done; err != nil {
		t.Fatalf("run: %v", err)
	}
	if deliveredDigest(t, store, id) != digest {
		t.Fatal("the delivered file is not the artifact")
	}
	if why := l.broken(); why != "" {
		t.Fatal(why)
	}
}

// A checkpoint that ends within half an interval never holds a connection: the
// next one starts in the background half an interval after its snapshot, and
// no chunk waits for it. The schedule reads a clock the test moves: each chunk
// moves it a thirty-second of an interval, and it stands still while a checkpoint
// runs, so every checkpoint ends at once on that clock however long its record
// write takes.
func TestAShortCheckpointHoldsNoConnection(t *testing.T) {
	body, digest := payload(t, minParallel)
	srv := &throttledRanges{body: body, rateFor: func(int64) int { return 2 << 20 }}
	server := httptest.NewServer(srv)
	defer server.Close()
	r, store, id := segmentJob(t, body, digest, server.URL+"/blob.bin")
	var (
		mu      sync.Mutex
		now     = time.Unix(1<<30, 0)
		keeping bool
	)
	r.landClock = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	l := &landLog{interval: r.PersistInterval}
	l.onEvent = func(_ *landLog, e landEvent) {
		mu.Lock()
		defer mu.Unlock()
		switch e.kind {
		case landSnapshot:
			keeping = true
		case landKept:
			keeping = false
		case landWritten:
			if !keeping {
				now = now.Add(r.PersistInterval / 32)
			}
		}
	}
	traceLanding(r, l)
	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("run: %v", err)
	}
	if deliveredDigest(t, store, id) != digest {
		t.Fatal("the delivered file is not the artifact")
	}
	if why := l.broken(); why != "" {
		t.Fatal(why)
	}
	if n := l.count(landSnapshot); n < 3 {
		t.Fatalf("the transfer took %d checkpoints; it runs several intervals", n)
	}
	if n := l.count(landWaited); n > 0 {
		t.Fatalf("%d chunks waited for a checkpoint that ended within half an interval", n)
	}
}
