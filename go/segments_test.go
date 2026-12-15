package download

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// throttledRanges serves ranges of body, each request at the rate rateFor
// gives for the range's first byte, as a CDN throttles each connection. It
// counts the requests open at once and the most ever open.
type throttledRanges struct {
	body    []byte
	rateFor func(start int64) int
	open    atomic.Int32
	peak    atomic.Int32
	sent    atomic.Int64
	// firstAsked and firstServed are the length the request from byte 0
	// asked for and the bytes it was handed.
	firstAsked, firstServed atomic.Int64
	// wrote, when set, receives the body offset and length of each write
	// the client's connection accepted.
	wrote func(at, n int64)
}

func (s *throttledRanges) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := s.open.Add(1)
	// A request stops counting when the client closes its connection, as a
	// cut range does, even while this handler has not yet noticed.
	var closed sync.Once
	stop := func() { closed.Do(func() { s.open.Add(-1) }) }
	defer stop()
	go func() { <-r.Context().Done(); stop() }()
	for {
		p := s.peak.Load()
		if now <= p || s.peak.CompareAndSwap(p, now) {
			break
		}
	}
	from, end := int64(0), int64(len(s.body))
	if spec, ok := strings.CutPrefix(r.Header.Get("Range"), "bytes="); ok {
		first, last, _ := strings.Cut(spec, "-")
		from, _ = strconv.ParseInt(first, 10, 64)
		if last != "" {
			n, _ := strconv.ParseInt(last, 10, 64)
			end = min(n+1, end)
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", from, end-1, len(s.body)))
		w.Header().Set("Content-Length", strconv.FormatInt(end-from, 10))
		w.Header().Set("ETag", `"v1"`)
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.Itoa(len(s.body)))
	}
	rate := s.rateFor(from)
	began := time.Now()
	var sent int64
	if from == 0 {
		s.firstAsked.Store(end - from)
	}
	for at := from; at < end; {
		n := min(end-at, 64<<10)
		// A token bucket per request: the bytes sent so far may not run ahead
		// of the rate since the request began.
		time.Sleep(time.Until(began.Add(time.Duration(sent+n) * time.Second / time.Duration(rate))))
		if from == 0 {
			// Counted before the write, so the count is never behind what
			// the client can have received.
			s.firstServed.Add(n)
		}
		if _, err := w.Write(s.body[at : at+n]); err != nil {
			return
		}
		s.sent.Add(n)
		if s.wrote != nil {
			s.wrote(at, n)
		}
		sent += n
		at += n
	}
}

func segmentJob(t *testing.T, body []byte, digest, loc string) (*Runner, job.Store, string) {
	t.Helper()
	r, store, id := parallelJob(t, body, digest, loc)
	r.SegmentFloor = 1
	r.SegmentWindow = 150 * time.Millisecond
	r.PersistInterval = 100 * time.Millisecond
	prev := minSplit
	minSplit = 256 << 10
	t.Cleanup(func() { minSplit = prev })
	return r, store, id
}

func deliveredDigest(t *testing.T, store job.Store, id string) string {
	t.Helper()
	got, err := os.ReadFile(finalOf(t, store, id))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(got)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// A range whose end the owner moves earlier stops at the new end, and the
// copy reports the range whole [DL-R55].
func TestARangeStopsAtTheEndItWasCutTo(t *testing.T) {
	body := bytes.Repeat([]byte("0123456789abcdef"), 1<<14) // 256 KiB
	out := &memAt{buf: make([]byte, len(body))}
	cut := newRangeCut(job.Range{Start: 0, End: int64(len(body))})
	// A reader that cuts the range after the first chunk, as a free
	// connection splitting it would.
	first := true
	src := readerFunc(func(p []byte) (int, error) {
		if first {
			first = false
			n := copy(p[:64<<10], body)
			return n, nil
		}
		if _, ok := cut.split(1); !ok {
			t.Fatal("the range could not be split")
		}
		return copy(p, body[64<<10:]), nil
	})
	req := RangeRequest{Range: job.Range{Start: 0, End: int64(len(body))}, Out: out, Cut: cut}
	if err := copyRange(context.Background(), req, src); err != nil {
		t.Fatalf("a cut range failed: %v", err)
	}
	end := cut.End()
	if end <= 64<<10 || end >= int64(len(body)) {
		t.Fatalf("the cut moved the end to %d", end)
	}
	if !bytes.Equal(out.buf[:end], body[:end]) || bytes.Count(out.buf[end:], []byte{0}) != len(body)-int(end) {
		t.Fatal("bytes past the cut were written")
	}
	// A cut range does not split below twice the least half.
	small := newRangeCut(job.Range{Start: 0, End: 3})
	if _, ok := small.split(2); ok {
		t.Fatal("split a remainder smaller than two halves")
	}
}

// When no range is left to start, free connections split the slow one: an
// artifact whose first range trickles at 1 MiB/s ends long before that range
// alone could, and the digest verifies [DL-R55].
func TestFreeConnectionsSplitTheSlowestRange(t *testing.T) {
	body, digest := payload(t, minParallel)
	const slow = 1 << 20
	srv := &throttledRanges{body: body, rateFor: func(start int64) int {
		if start == 0 {
			return slow
		}
		return 64 << 20
	}}
	server := httptest.NewServer(srv)
	defer server.Close()
	r, store, id := segmentJob(t, body, digest, server.URL+"/blob.bin")
	if err := r.Run(t.Context(), id); err != nil {
		t.Fatalf("run: %v", err)
	}
	if deliveredDigest(t, store, id) != digest {
		t.Fatal("the delivered file is not the artifact")
	}
	// The download ends once every byte is in. The slow range's own request
	// served only part of what it asked for: a freed connection fetched the
	// rest.
	asked, served := srv.firstAsked.Load(), srv.firstServed.Load()
	if asked == 0 || served >= asked {
		t.Fatalf("the slow range was handed %d of its %d bytes itself; no free connection split it", served, asked)
	}
	t.Logf("the slow range was handed %d of its %d bytes; free connections fetched the rest", served, asked)
}

// The segment count grows while the rate rises and stops at the per-host cap
// of one host [DL-R48, DL-R55].
func TestTheSegmentCountGrowsToTheHostCap(t *testing.T) {
	body, digest := payload(t, minParallel)
	srv := &throttledRanges{body: body, rateFor: func(int64) int { return 3 << 20 }}
	server := httptest.NewServer(srv)
	defer server.Close()
	r, store, id := segmentJob(t, body, digest, server.URL+"/blob.bin")
	var mu sync.Mutex
	var counts []int
	segmentTrace = func(n int) { mu.Lock(); counts = append(counts, n); mu.Unlock() }
	t.Cleanup(func() { segmentTrace = nil })
	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("run: %v", err)
	}
	if deliveredDigest(t, store, id) != digest {
		t.Fatal("the delivered file is not the artifact")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(counts) == 0 || counts[0] != segmentsStart {
		t.Fatalf("the count did not start at %d: %v", segmentsStart, counts)
	}
	most := 0
	for _, n := range counts {
		most = max(most, n)
	}
	if most != HostConnections {
		t.Fatalf("the count reached %d, want the host cap %d: %v", most, HostConnections, counts)
	}
	if peak := srv.peak.Load(); peak > HostConnections {
		t.Fatalf("%d requests were open to one host", peak)
	}
	t.Logf("counts %v, peak %d open", counts, srv.peak.Load())
}

// A segmented transfer stopped part way keeps what each connection landed:
// the next run fetches again only bytes the first run was sent before the
// stop and had not saved, at most one persistence interval of each
// connection [DL-R34, DL-R55]. Bytes the server writes after the stop, and
// bytes past the end of a range the client cut, never reached the job and
// are not counted as fetched again.
func TestAStoppedSegmentedTransferKeepsWhatLanded(t *testing.T) {
	body, digest := payload(t, minParallel)
	const rate = 3 << 20
	srv := &throttledRanges{body: body, rateFor: func(int64) int { return rate }}
	// before marks each body byte the server wrote before the stop; again
	// counts the bytes the resume is sent at marked offsets.
	before := make([]bool, len(body))
	var mu sync.Mutex
	var stopped, resumed bool
	var again int64
	srv.wrote = func(at, n int64) {
		mu.Lock()
		defer mu.Unlock()
		for i := at; i < at+n; i++ {
			switch {
			case resumed && before[i]:
				again++
			case !stopped && !resumed:
				before[i] = true
			}
		}
	}
	server := httptest.NewServer(srv)
	defer server.Close()
	r, store, id := segmentJob(t, body, digest, server.URL+"/blob.bin")
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		for srv.sent.Load() < int64(len(body))/3 {
			time.Sleep(10 * time.Millisecond)
		}
		mu.Lock()
		stopped = true
		mu.Unlock()
		cancel()
	}()
	if err := r.Run(ctx, id); err == nil {
		t.Fatal("the stopped run reported success")
	}
	rec, err := store.Load(id)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Progress.Done < int64(len(body))/4 {
		t.Fatalf("the stopped run kept %d of the %d bytes it was sent", rec.Progress.Done, srv.sent.Load())
	}
	mu.Lock()
	resumed = true
	mu.Unlock()
	if err := r.Run(context.Background(), id); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if deliveredDigest(t, store, id) != digest {
		t.Fatal("the delivered file is not the artifact")
	}
	// Six connections at most, each losing at most one interval's bytes.
	slack := int64(HostConnections) * rate * int64(r.PersistInterval) / int64(time.Second)
	mu.Lock()
	defer mu.Unlock()
	if again > slack {
		t.Fatalf("the resume fetched %d bytes the stopped run was sent again, past one interval of six connections (%d)", again, slack)
	}
	t.Logf("fetched again %d of %d sent in all", again, srv.sent.Load()-int64(len(body)))
}

// The count is bounded by the per-host cap of each serving host, and by 16.
func TestTheSegmentLimitFollowsTheServingHosts(t *testing.T) {
	src := func(loc string) rangeSource { return rangeSource{src: Source{Locator: loc}} }
	if n := segmentLimit([]rangeSource{src("https://a.example/x"), src("https://A.example:443/y")}); n != HostConnections {
		t.Fatalf("one host carries %d", n)
	}
	if n := segmentLimit([]rangeSource{src("https://a.example/x"), src("https://b.example/x")}); n != 2*HostConnections {
		t.Fatalf("two hosts carry %d", n)
	}
	if n := segmentLimit([]rangeSource{src("https://a.example/x"), src("https://b.example/x"), src("https://c.example/x")}); n != segmentsMax {
		t.Fatalf("three hosts carry %d", n)
	}
}

type memAt struct {
	mu  sync.Mutex
	buf []byte
}

func (m *memAt) WriteAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return copy(m.buf[off:], p), nil
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }
