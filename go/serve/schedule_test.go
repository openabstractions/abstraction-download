package serve

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	request "github.com/openabstractions/abstraction-download/go/abstraction/download/request"
	"github.com/openabstractions/abstraction-download/go/netcost"
	identity "github.com/openabstractions/abstraction-identity"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// noCostSource keeps these tests off the platform's network cost source.
func noCostSource() (netcost.Source, error) { return nil, errors.New("cost not required") }

// served is one chunk an origin wrote: when, for which path, how many bytes.
type served struct {
	at   time.Time
	path string
	n    int
	// from is where a request's Range starts.
	from int
}

// line is an origin whose every response shares one throttled line, as the
// connections of one home internet link do. Bytes leave in the order they
// were asked for, at rate bytes per second across all of them.
type line struct {
	rate   int
	bodies map[string][]byte
	// refuse answers the first request with 429 and this Retry-After.
	refuse string

	mu       sync.Mutex
	next     time.Time
	sending  int // responses sending a body
	chunks   []served
	requests []served
	refused  time.Time
	// hold, when set, stops each response of its path at a byte offset until
	// the test releases it.
	hold *lineHold
	// heldAtStart stops each response of its paths before the first byte
	// until the test releases it.
	heldAtStart map[string]*lineHold
}

// lineHold stops a path's responses at offset. A held response whose client
// goes away closes dropped; release lets every response past offset.
type lineHold struct {
	path        string
	offset      int
	reached     chan struct{}
	dropped     chan struct{}
	release     chan struct{}
	reachOnce   sync.Once
	dropOnce    sync.Once
	releaseOnce sync.Once
}

func newLineHold(path string, offset int) *lineHold {
	return &lineHold{path: path, offset: offset, reached: make(chan struct{}), dropped: make(chan struct{}), release: make(chan struct{})}
}

func (h *lineHold) open() { h.releaseOnce.Do(func() { close(h.release) }) }

// wait holds a response that has reached the offset. It reports false when
// the client went away first.
func (h *lineHold) wait(r *http.Request, at int) bool {
	if h == nil || r.URL.Path != h.path || at < h.offset {
		return true
	}
	h.reachOnce.Do(func() { close(h.reached) })
	select {
	case <-h.release:
		return true
	case <-r.Context().Done():
		h.dropOnce.Do(func() { close(h.dropped) })
		return false
	}
}

// lineCatchUp is how far behind its schedule a busy line may fall and still
// make the time up. A sender woken late by a loaded machine, or held by a
// reader that paused for a checkpoint's fsync, sends what it owes at once, as
// a link's buffers do. A line that stood idle owes nothing: the first
// response after it starts on the clock.
const lineCatchUp = 250 * time.Millisecond

func (l *line) take(n int) {
	l.mu.Lock()
	now := time.Now()
	if earliest := now.Add(-lineCatchUp); l.next.Before(earliest) {
		l.next = earliest
	}
	at := l.next
	l.next = l.next.Add(time.Duration(n) * time.Second / time.Duration(l.rate))
	l.mu.Unlock()
	time.Sleep(time.Until(at))
}

func (l *line) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	l.mu.Lock()
	l.requests = append(l.requests, served{at: time.Now(), path: r.URL.Path})
	if l.refuse != "" && l.refused.IsZero() {
		l.refused = time.Now()
		l.mu.Unlock()
		w.Header().Set("Retry-After", l.refuse)
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	body, ok := l.bodies[r.URL.Path]
	l.mu.Unlock()
	if !ok {
		http.NotFound(w, r)
		return
	}
	// Ranges are honoured, so a resumed transfer asks only for the rest.
	from, end := 0, len(body)
	if spec, ok := strings.CutPrefix(r.Header.Get("Range"), "bytes="); ok {
		first, last, _ := strings.Cut(spec, "-")
		from, _ = strconv.Atoi(first)
		l.mu.Lock()
		l.requests[len(l.requests)-1].from = from
		l.mu.Unlock()
		if last != "" {
			n, _ := strconv.Atoi(last)
			end = min(n+1, len(body))
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", from, end-1, len(body)))
		w.Header().Set("Content-Length", strconv.Itoa(end-from))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	}
	l.mu.Lock()
	if now := time.Now(); l.sending == 0 && l.next.Before(now) {
		l.next = now
	}
	l.sending++
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.sending--
		l.mu.Unlock()
	}()
	if !l.heldAtStart[r.URL.Path].wait(r, from) {
		return
	}
	for at := from; at < end; {
		n := min(end-at, 32<<10)
		if l.hold != nil && at < l.hold.offset {
			n = min(n, l.hold.offset-at)
		}
		if !l.hold.wait(r, at) {
			return
		}
		l.take(n)
		written, err := w.Write(body[at : at+n])
		l.mu.Lock()
		l.chunks = append(l.chunks, served{at: time.Now(), path: r.URL.Path, n: written})
		l.mu.Unlock()
		if err != nil {
			return
		}
		at += written
	}
}

// lineShareService runs the tests that measure a job's share of the line on
// the production checkpoint interval, with fastRunner's short lease. A
// checkpoint holds the transfer's read path through an fsync, and
// fastRunner's one every 50 ms cost a loaded machine more of the line than
// the share these tests measure.
func lineShareService(t *testing.T) {
	configureRunner = func(r *download.Runner) { r.LeaseTTL = 2 * time.Second }
	t.Cleanup(func() { configureRunner = func(*download.Runner) {} })
}

// sent is how many bytes of path left between from and to.
func (l *line) sent(path string, from, to time.Time) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	total := 0
	for _, c := range l.chunks {
		if c.path == path && c.at.After(from) && !c.at.After(to) {
			total += c.n
		}
	}
	return total
}

func (l *line) total(path string) int {
	return l.sent(path, time.Time{}, time.Now().Add(time.Hour))
}

func requestOf(t *testing.T, body []byte, url string) []byte {
	t.Helper()
	return request.Encode(&request.Request{
		Artifact: request.Artifact{Digest: fmt.Sprintf("sha256:%x", sha256.Sum256(body)), Size: int64(len(body))},
		Sources:  []request.Source{{Scheme: "http", Locator: url}},
	})
}

// appBinding is a local app as the runtime authenticates it.
func appBinding(t *testing.T, name string) acceptanceprovider.Binding {
	t.Helper()
	me, err := identity.Self()
	if err != nil {
		t.Fatal(err)
	}
	account, err := me.Account()
	if err != nil {
		t.Fatal(err)
	}
	program := identity.CanonicalProgramPath(filepath.Join(t.TempDir(), name))
	scope, err := acceptanceprovider.LocalSubjectScope(me.Kind, account, program)
	if err != nil {
		t.Fatal(err)
	}
	return acceptanceprovider.Binding{Scope: scope, Origin: "local", Subject: &acceptanceprovider.AuthenticatedSubject{AccountKind: me.Kind, Account: account, Executable: program, Program: program}}
}

// submitAs submits a download as app and returns its identity and operation.
func submitAs(t *testing.T, p *acceptanceprovider.Provider, app acceptanceprovider.Binding, key string, raw []byte) (api.RequestIdentity, string) {
	t.Helper()
	bound := p.BindBinding(app)
	window, err := bound.GetHistoryWindow()
	if err != nil {
		t.Fatal(err)
	}
	id := api.RequestIdentity{Key: key, HistoryEpoch: window.HistoryEpoch}
	v, err := bound.Submit(api.Submission{Identity: id, Kind: download.Kind, Spec: raw})
	if err != nil || v.Outcome != api.AcceptanceOutcomeAccepted {
		t.Fatalf("submit %s: %+v %v", key, v, err)
	}
	return id, v.Receipt.OperationID
}

func stateAs(t *testing.T, p *acceptanceprovider.Provider, app acceptanceprovider.Binding, id api.RequestIdentity) *api.OperationSnapshot {
	t.Helper()
	v, err := p.BindOperationsBinding(app).ObserveWork(id)
	if err != nil || v.Outcome != api.ObservationOutcomeObserved || v.Snapshot == nil {
		t.Fatalf("observe: %+v %v", v, err)
	}
	if s := v.Snapshot.State.String(); s == "failed" || s == "cancelled" {
		t.Fatalf("operation %s ended %s: %+v", id.Key, s, v.Snapshot.Failure)
	}
	return v.Snapshot
}

func resultAs(t *testing.T, p *acceptanceprovider.Provider, app acceptanceprovider.Binding, id api.RequestIdentity) []byte {
	t.Helper()
	var out []byte
	for {
		v, err := p.BindOperationsBinding(app).ReadResult(id, int64(len(out)), 65536)
		if err != nil || v.Outcome.String() != "data" {
			t.Fatalf("read result at %d: %+v %v", len(out), v, err)
		}
		out = append(out, v.Chunk.Data...)
		if v.Chunk.EOF {
			return out
		}
	}
}

// A 429 with Retry-After holds every request to that host until the time it
// named: the refused job's own retry and a second job's first request alike.
// The refused job retries at that time, without the backoff [DL-R49].
func TestHTTPExecutionSendsNothingBeforeRetryAfter(t *testing.T) {
	first, second := testBody(64<<10), testBody(96<<10)
	origin := &line{rate: 64 << 20, refuse: "2", bodies: map[string][]byte{"/first": first, "/second": second}}
	server := httptest.NewServer(origin)
	defer server.Close()
	fastService(t)
	p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "retry-owner", HTTPExecution{NetworkCost: noCostSource})
	if err != nil {
		t.Fatal(err)
	}
	app := appBinding(t, "app.exe")
	one, _ := submitAs(t, p, app, "first", requestOf(t, first, server.URL+"/first"))
	execute(t, p)
	waitFor(t, "the origin's 429", 20*time.Second, func() bool {
		origin.mu.Lock()
		defer origin.mu.Unlock()
		return !origin.refused.IsZero()
	})
	two, _ := submitAs(t, p, app, "second", requestOf(t, second, server.URL+"/second"))
	waitFor(t, "both downloads", 30*time.Second, func() bool {
		return stateAs(t, p, app, one).State.String() == "complete" && stateAs(t, p, app, two).State.String() == "complete"
	})
	if !bytes.Equal(resultAs(t, p, app, one), first) || !bytes.Equal(resultAs(t, p, app, two), second) {
		t.Fatal("results differ from the origin's bytes")
	}
	origin.mu.Lock()
	defer origin.mu.Unlock()
	allowed := origin.refused.Add(2 * time.Second)
	var retried time.Time
	for _, r := range origin.requests[1:] {
		if r.at.Before(allowed) {
			t.Fatalf("%s was asked at %s, %s after a 429 that asked for 2 s", r.path, r.at.Format(time.StampMilli), r.at.Sub(origin.refused))
		}
		if r.path == "/first" && retried.IsZero() {
			retried = r.at
		}
	}
	// Honoured exactly: the refused job is tried again when the host's time
	// comes, not after the retry backoff's floor of 5 s on top of it.
	if retried.IsZero() || retried.Sub(allowed) > 3*time.Second {
		t.Fatalf("the refused job retried %s after the host's time", retried.Sub(allowed))
	}
}

// Two apps asking for one digest from the same source make one transfer: the
// origin sends the artifact's bytes once, and each app reads the whole
// artifact [DL-R50].
func TestHTTPExecutionTwoAppsOneDigestMakeOneTransfer(t *testing.T) {
	body := testBody(6 << 20)
	origin := &line{rate: 8 << 20, bodies: map[string][]byte{"/model": body}}
	server := httptest.NewServer(origin)
	defer server.Close()
	fastService(t)
	p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "coalesce-owner", HTTPExecution{NetworkCost: noCostSource})
	if err != nil {
		t.Fatal(err)
	}
	a, b := appBinding(t, "app-a.exe"), appBinding(t, "app-b.exe")
	raw := requestOf(t, body, server.URL+"/model")
	ida, _ := submitAs(t, p, a, "model", raw)
	idb, _ := submitAs(t, p, b, "model", raw)
	execute(t, p)
	waitFor(t, "both apps' downloads", 30*time.Second, func() bool {
		return stateAs(t, p, a, ida).State.String() == "complete" && stateAs(t, p, b, idb).State.String() == "complete"
	})
	if !bytes.Equal(resultAs(t, p, a, ida), body) || !bytes.Equal(resultAs(t, p, b, idb), body) {
		t.Fatal("an app read bytes that differ from the artifact")
	}
	if got := origin.total("/model"); got != len(body) {
		t.Fatalf("the origin sent %d bytes for a %d-byte artifact two apps asked for", got, len(body))
	}
}

// An interactive download started during a big background one gets most of
// the line within 2 s: the background transfer pauses at once, keeps what
// landed, and finishes after the interactive one without fetching it again
// [DL-R46].
func TestHTTPExecutionInteractiveTakesTheLineFromBackground(t *testing.T) {
	const rate = 4 << 20
	big, small := testBody(24<<20), testBody(12<<20)
	origin := &line{rate: rate, bodies: map[string][]byte{"/big": big, "/small": small}}
	server := httptest.NewServer(origin)
	defer server.Close()
	lineShareService(t)
	classes := &download.Classes{}
	p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "class-owner", HTTPExecution{NetworkCost: noCostSource, Classes: classes})
	if err != nil {
		t.Fatal(err)
	}
	app := appBinding(t, "app.exe")
	bg, bgOperation := submitAs(t, p, app, "big", requestOf(t, big, server.URL+"/big"))
	classes.Set(bgOperation, download.ClassBackground)
	execute(t, p)
	waitFor(t, "the background download under way", 20*time.Second, func() bool { return origin.total("/big") >= 2<<20 })
	fg, fgOperation := submitAs(t, p, app, "small", requestOf(t, small, server.URL+"/small"))
	classes.Raise(fgOperation)
	started := time.Now()
	waitFor(t, "the interactive download", 30*time.Second, func() bool {
		return stateAs(t, p, app, fg).State.String() == "complete"
	})
	// The second second after the interactive job arrived.
	got := origin.sent("/small", started.Add(time.Second), started.Add(2*time.Second))
	if got < rate*8/10 {
		t.Fatalf("the interactive download got %d bytes in its second second, %.0f%% of the line", got, 100*float64(got)/rate)
	}
	if leaked := origin.sent("/big", started.Add(time.Second), started.Add(2*time.Second)); leaked > rate/10 {
		t.Fatalf("the background download still took %d bytes while the interactive one ran", leaked)
	}
	waitFor(t, "the background download after it", 30*time.Second, func() bool {
		return stateAs(t, p, app, bg).State.String() == "complete"
	})
	if !bytes.Equal(resultAs(t, p, app, bg), big) || !bytes.Equal(resultAs(t, p, app, fg), small) {
		t.Fatal("results differ from the origin's bytes")
	}
	// Resume kept what landed before the pause: at most what was in flight
	// when it paused is sent twice.
	if extra := origin.total("/big") - len(big); extra > 1<<20 {
		t.Fatalf("the background download fetched %d bytes again after its pause", extra)
	}
	t.Logf("interactive: %.0f%% of the line in its second second", 100*float64(got)/rate)
}

// waitHeld waits until the held path has reached its offset.
func waitHeld(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	waitFor(t, what, testWait(t), func() bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	})
}
