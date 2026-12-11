package download

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

func ids(cs []candidate) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.id
	}
	return out
}

// Interactive starts before normal and normal before background, whatever the
// store's order [DL-R46].
func TestScheduleStartsByClass(t *testing.T) {
	cands := []candidate{
		{id: "bg", class: ClassBackground, order: 0},
		{id: "n", class: ClassNormal, order: 1},
		{id: "i", class: ClassInteractive, order: 2},
	}
	starts, pauses, _ := schedule(cands, nil, 2, nil)
	if got := ids(starts); !slices.Equal(got, []string{"i", "n"}) || len(pauses) != 0 {
		t.Fatalf("starts %v pauses %v, want [i n] and none", got, pauses)
	}
	// Background starts when nothing interactive runs or waits.
	starts, _, _ = schedule([]candidate{{id: "bg", class: ClassBackground}, {id: "n2", class: ClassNormal, order: 1}}, nil, 3, nil)
	if got := ids(starts); !slices.Equal(got, []string{"n2", "bg"}) {
		t.Fatalf("starts %v, want [n2 bg]", got)
	}
}

// An interactive job pauses running background work and keeps waiting
// background work from starting; normal work keeps running [DL-R46].
func TestSchedulePausesBackgroundForInteractive(t *testing.T) {
	active := []activeJob{
		{view: candidate{id: "bg1", class: ClassBackground}},
		{view: candidate{id: "bg2", class: ClassBackground}},
		{view: candidate{id: "n", class: ClassNormal}},
	}
	cands := []candidate{{id: "i", class: ClassInteractive}, {id: "bg3", class: ClassBackground, order: 1}}
	starts, pauses, _ := schedule(cands, active, 3, nil)
	slices.Sort(pauses)
	if !slices.Equal(pauses, []string{"bg1", "bg2"}) {
		t.Fatalf("pauses %v, want [bg1 bg2]", pauses)
	}
	if got := ids(starts); !slices.Equal(got, []string{"i"}) {
		t.Fatalf("starts %v, want [i]", got)
	}
	// A paused job no longer holds a slot, and nothing background starts
	// while the interactive one runs.
	active = []activeJob{{view: candidate{id: "i", class: ClassInteractive}}, {view: candidate{id: "bg1", class: ClassBackground}, paused: true}}
	starts, pauses, _ = schedule([]candidate{{id: "bg2", class: ClassBackground}, {id: "n2", class: ClassNormal, order: 1}}, active, 2, nil)
	if got := ids(starts); !slices.Equal(got, []string{"n2"}) || len(pauses) != 0 {
		t.Fatalf("starts %v pauses %v, want [n2] and none", got, pauses)
	}
}

// Apps take turns within a class, and an app holding half the slots yields
// to another app that waits [DL-R47].
func TestScheduleSharesSlotsBetweenApps(t *testing.T) {
	var cands []candidate
	for i := range 4 {
		cands = append(cands, candidate{id: "a" + string(rune('0'+i)), app: "A", order: i})
	}
	cands = append(cands, candidate{id: "b0", app: "B", order: 10}, candidate{id: "b1", app: "B", order: 11})
	starts, _, _ := schedule(cands, nil, 4, nil)
	apps := map[string]int{}
	for _, s := range starts {
		apps[s.app]++
	}
	if apps["A"] != 2 || apps["B"] != 2 {
		t.Fatalf("starts %v, want two of each app", ids(starts))
	}
	// A already holds three of four slots; the free one goes to B although
	// A's jobs are older.
	active := []activeJob{{view: candidate{id: "a0", app: "A"}}, {view: candidate{id: "a1", app: "A"}}, {view: candidate{id: "a2", app: "A"}}}
	starts, _, _ = schedule([]candidate{{id: "a3", app: "A", order: 0}, {id: "b0", app: "B", order: 1}}, active, 4, map[string]int{"A": 3})
	if got := ids(starts); !slices.Equal(got, []string{"b0"}) {
		t.Fatalf("starts %v, want [b0]", got)
	}
	// With nobody else waiting, a slot is never left idle.
	starts, _, _ = schedule([]candidate{{id: "a3", app: "A"}}, active, 4, nil)
	if got := ids(starts); !slices.Equal(got, []string{"a3"}) {
		t.Fatalf("starts %v, want [a3]", got)
	}
}

// A job for the same digest joins a running transfer only through a source
// both name without a credential, and lends that transfer its class
// [DL-R50].
func TestScheduleCoalescesByDigest(t *testing.T) {
	d := "sha256:" + strings.Repeat("ab", 32)
	running := activeJob{view: candidate{id: "first", class: ClassBackground, digest: d, open: []string{"https://h/f"}, first: "https://h/f"}}
	same := candidate{id: "same", class: ClassInteractive, digest: d, open: []string{"https://h/f"}, first: "https://h/f"}
	starts, pauses, _ := schedule([]candidate{same}, []activeJob{running}, 3, nil)
	if len(starts) != 0 || len(pauses) != 0 {
		t.Fatalf("starts %v pauses %v: the joining job must wait, and the transfer it joined must not pause", ids(starts), pauses)
	}
	// A digest alone grants no bytes: another locator, or one this job names
	// only with a credential, runs its own transfer.
	other := candidate{id: "other", digest: d, open: []string{"https://elsewhere/f"}}
	credentialed := candidate{id: "credentialed", digest: d}
	starts, _, _ = schedule([]candidate{other, credentialed}, []activeJob{running}, 3, nil)
	if got := ids(starts); !slices.Equal(got, []string{"other", "credentialed"}) {
		t.Fatalf("starts %v, want both to run their own transfers", got)
	}
	// Two waiting jobs for the same bytes start one transfer.
	starts, _, _ = schedule([]candidate{{id: "x", digest: d, open: []string{"https://h/f"}, first: "https://h/f"}, {id: "y", digest: d, open: []string{"https://h/f"}, order: 1}}, nil, 3, nil)
	if got := ids(starts); !slices.Equal(got, []string{"x"}) {
		t.Fatalf("starts %v, want [x]", got)
	}
	// A transfer that opens another app's own server first holds back
	// nobody, although it also names the common source.
	trickle := activeJob{view: candidate{id: "trickle", digest: d, open: []string{"https://slow/f", "https://h/f"}, first: "https://slow/f"}}
	starts, _, _ = schedule([]candidate{same}, []activeJob{trickle}, 3, nil)
	if got := ids(starts); !slices.Equal(got, []string{"same"}) {
		t.Fatalf("starts %v, want [same]", got)
	}
}

func TestClassReadsUnknownAsNormal(t *testing.T) {
	rec := &job.Record{}
	if ClassOf(rec) != ClassNormal {
		t.Fatal("absent schedule@1 must read normal")
	}
	SetClass(rec, ClassBackground)
	if string(rec.Extensions[ScheduleExtension]) != `{"class":"background"}` || ClassOf(rec) != ClassBackground {
		t.Fatalf("extension %s", rec.Extensions[ScheduleExtension])
	}
	rec.Extensions[ScheduleExtension] = json.RawMessage(`{"class":"urgent","later":1}`)
	if ClassOf(rec) != ClassNormal {
		t.Fatal("an unknown class must read normal")
	}
	SetClass(rec, ClassNormal)
	if _, ok := rec.Extensions[ScheduleExtension]; ok {
		t.Fatal("normal is written as an absent extension")
	}
}

func TestRetryAfterHeaderForms(t *testing.T) {
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	if at, ok := retryAfter("40", now); !ok || !at.Equal(now.Add(40*time.Second)) {
		t.Fatalf("seconds: %v %v", at, ok)
	}
	if at, ok := retryAfter("Mon, 23 Nov 2026 12:01:00 GMT", now); !ok || !at.Equal(now.Add(time.Minute)) {
		t.Fatalf("date: %v %v", at, ok)
	}
	for _, v := range []string{"", "0", "-3", "soon", "Mon, 23 Nov 2026 11:00:00 GMT"} {
		if _, ok := retryAfter(v, now); ok {
			t.Fatalf("%q read as a wait", v)
		}
	}
}

// The backoff is jittered within JOB-B2's bound, and the same attempt reads
// the same time on every sweep [DL-R49].
func TestRetryBackoffIsJitteredWithinTheBound(t *testing.T) {
	seen := map[time.Duration]bool{}
	for i := range 50 {
		rec := &job.Record{ID: "job-" + string(rune('a'+i%26)) + string(rune('a'+i/26)), Lease: job.Lease{Epoch: 3}}
		setFailure(rec, ErrShortTransfer)
		rec.UpdatedAt = job.At(time.Unix(1_800_000_000, 0))
		wait := RetryAfter(rec).Sub(rec.UpdatedAt.Time)
		if wait < RetryFloor || wait > 4*RetryDelay {
			t.Fatalf("epoch 3 wait %s outside [%s, %s]", wait, RetryFloor, 4*RetryDelay)
		}
		if again := RetryAfter(rec).Sub(rec.UpdatedAt.Time); again != wait {
			t.Fatalf("the same attempt read %s then %s", wait, again)
		}
		seen[wait.Round(time.Second)] = true
	}
	if len(seen) < 10 {
		t.Fatalf("50 jobs drew only %d distinct waits", len(seen))
	}
}

// At most HostConnections requests are open to one host at once, across
// every caller in the process, and a slot comes back when its body closes
// [DL-R48].
func TestHostConnectionsAreCapped(t *testing.T) {
	var open, peak atomic.Int32
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := open.Add(1)
		defer open.Add(-1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
		io.WriteString(w, "ok")
	}))
	defer server.Close()
	const callers = HostConnections + 4
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	for i := range callers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var out strings.Builder
			_, err := HTTP{}.Fetch(context.Background(), Request{Source: Source{Scheme: "http", Locator: server.URL + "/f" + string(rune('a'+i))}, Out: &out})
			errs <- err
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for open.Load() < HostConnections && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	if got := open.Load(); got != HostConnections {
		t.Fatalf("%d requests open to one host, want %d", got, HostConnections)
	}
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if p := peak.Load(); p != HostConnections {
		t.Fatalf("peak %d open requests, want %d", p, HostConnections)
	}
}

// A 429 with Retry-After holds every request to that host, from any caller,
// until the time it named [DL-R49].
func TestRetryAfterHoldsTheHost(t *testing.T) {
	var mu sync.Mutex
	var times []time.Time
	var refusedAt time.Time
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		times = append(times, time.Now())
		if refusedAt.IsZero() {
			refusedAt = time.Now()
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		io.WriteString(w, "ok")
	}))
	defer server.Close()
	fetch := func(path string) error {
		var out strings.Builder
		_, err := HTTP{}.Fetch(context.Background(), Request{Source: Source{Scheme: "http", Locator: server.URL + path}, Out: &out})
		return err
	}
	err := fetch("/first")
	var status *StatusError
	if !asStatus(err, &status) || status.RetryAt.IsZero() || !strings.Contains(err.Error(), "server asked to wait") {
		t.Fatalf("the 429 came back as %v", err)
	}
	if got := serverWait(err); !got.Equal(status.RetryAt) {
		t.Fatalf("serverWait %v, want %v", got, status.RetryAt)
	}
	// Another job's request to the same host waits in place.
	if err := fetch("/second"); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(times) != 2 || times[1].Sub(refusedAt) < time.Second {
		t.Fatalf("requests at %v after a 429 at %v asking for 1 s", times, refusedAt)
	}
}

func asStatus(err error, target **StatusError) bool {
	for err != nil {
		if s, ok := err.(*StatusError); ok {
			*target = s
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

// A wait longer than a request may hold its slot ends the attempt with the
// host's time, without a request [DL-R49].
func TestLongHostWaitEndsTheAttempt(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { requests.Add(1) }))
	defer server.Close()
	origin, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	host := hostKey(origin)
	until := time.Now().Add(waitInPlace + time.Minute)
	hosts.hold(host, until, true)
	t.Cleanup(func() { hosts.mu.Lock(); delete(hosts.hosts, host); hosts.mu.Unlock() })
	var out strings.Builder
	_, err = HTTP{}.Fetch(context.Background(), Request{Source: Source{Scheme: "http", Locator: server.URL + "/f"}, Out: &out})
	if got := serverWait(err); !got.Equal(until) || requests.Load() != 0 {
		t.Fatalf("err %v (wait %v), %d requests", err, got, requests.Load())
	}
	// A record whose only host is held is not adopted.
	spec, _ := json.Marshal(Spec{Sources: []Source{{Scheme: "http", Locator: server.URL + "/f"}}, Sink: Sink{Final: "x"}})
	r := &Runner{}
	if r.adoptable(&job.Record{Kind: Kind, Spec: spec}) {
		t.Fatal("a job whose only host is held was adoptable")
	}
}

// A host is one scheme, name and default-or-named port, and Retry-After never
// holds a host past retryAfterMax.
func TestHostKeyAndRetryAfterCap(t *testing.T) {
	key := func(raw string) string {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatal(err)
		}
		return hostKey(u)
	}
	if key("https://Example.com.:443/a") != key("https://example.com/b") {
		t.Fatal("one https host under three spellings has three limits")
	}
	if key("http://example.com/a") == key("https://example.com/a") {
		t.Fatal("a plaintext answer would hold the same name's https requests")
	}
	now := time.Date(2026, 11, 23, 12, 0, 0, 0, time.UTC)
	for _, v := range []string{"999999999", "Fri, 31 Dec 9999 23:59:59 GMT"} {
		if at, ok := retryAfter(v, now); !ok || !at.Equal(now.Add(retryAfterMax)) {
			t.Fatalf("%q held until %v", v, at)
		}
	}
}
