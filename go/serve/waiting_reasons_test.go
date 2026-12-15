package serve

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// Each test here submits through the real acceptance provider, runs the
// service's own execution against a local origin and reads the word through
// ObserveWork, the snapshot an app and the Panel read [DL-R60, JOB-A15]. The
// network's words are held by network_test.go (testCostNoticeMidTransfer).

// waitingService opens a provider whose execution reports live words, with
// the runner configured by configure after the test defaults.
func waitingService(t *testing.T, owner string, configure func(*download.Runner), execution HTTPExecution) (*acceptanceprovider.Provider, *download.LiveDownloads) {
	t.Helper()
	p, live, _ := waitingServiceRoot(t, owner, configure, execution)
	return p, live
}

// waitingServiceRoot is waitingService with the provider's root.
func waitingServiceRoot(t *testing.T, owner string, configure func(*download.Runner), execution HTTPExecution) (*acceptanceprovider.Provider, *download.LiveDownloads, string) {
	t.Helper()
	configureRunner = func(r *download.Runner) {
		fastRunner(r)
		if configure != nil {
			configure(r)
		}
	}
	t.Cleanup(func() { configureRunner = func(*download.Runner) {} })
	live := &download.LiveDownloads{}
	execution.NetworkCost = noCostSource
	execution.Live = live
	root := t.TempDir()
	p, err := acceptanceprovider.OpenWithExecutor(root, owner, execution)
	if err != nil {
		t.Fatal(err)
	}
	return p, live, root
}

// origin serves a line and closes after the service has stopped: the test's
// cleanups run last first, and this one is registered before execute's.
func origin(t *testing.T, h http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(h)
	t.Cleanup(func() {
		server.CloseClientConnections()
		server.Close()
	})
	return server
}

func waitingOf(t *testing.T, p *acceptanceprovider.Provider, app acceptanceprovider.Binding, id api.RequestIdentity) string {
	t.Helper()
	return stateAs(t, p, app, id).Waiting
}

// waitWord waits until the job's snapshot names want, or a word starting
// with want when it ends in a colon, and returns the word.
func waitWord(t *testing.T, p *acceptanceprovider.Provider, app acceptanceprovider.Binding, id api.RequestIdentity, want string) string {
	t.Helper()
	var got string
	end := time.Now().Add(20 * time.Second)
	for time.Now().Before(end) {
		got = waitingOf(t, p, app, id)
		if got == want || strings.HasSuffix(want, ":") && strings.HasPrefix(got, want) {
			return got
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s reads waiting %q; want %q", id.Key, got, want)
	return ""
}

// Downloads beyond the pool's slots name how many go before them [DL-R58].
func TestWaitingDownloadsNameHowManyAreAhead(t *testing.T) {
	line := &line{rate: 1 << 20, bodies: map[string][]byte{"/a": testBody(8 << 20), "/b": testBody(8 << 20), "/c": testBody(8 << 20)}}
	server := origin(t, line)
	p, live := waitingService(t, "ahead-owner", func(r *download.Runner) { r.Workers = 1 }, HTTPExecution{})
	app := appBinding(t, "app.exe")
	a, _ := submitAs(t, p, app, "a", requestOf(t, line.bodies["/a"], server.URL+"/a"))
	b, bOperation := submitAs(t, p, app, "b", requestOf(t, line.bodies["/b"], server.URL+"/b"))
	c, _ := submitAs(t, p, app, "c", requestOf(t, line.bodies["/c"], server.URL+"/c"))
	execute(t, p)
	waitFor(t, "the first download under way", 20*time.Second, func() bool { return line.total("/a") > 0 })
	// The app reads pool:ahead with no count; the count is the person's
	// (TestPoolAheadCountStaysWithTheOperator).
	waitWord(t, p, app, b, "pool:ahead")
	waitWord(t, p, app, c, "pool:ahead")
	if got := live.Waiting(bOperation); got != "pool:ahead:1" {
		t.Fatalf("the live status counts %q for the second download", got)
	}
	if got := waitingOf(t, p, app, a); got != "" {
		t.Fatalf("the moving download reads waiting %q", got)
	}
}

// Background work paused or held for interactive work says so [DL-R46].
func TestBackgroundDownloadNamesTheInteractiveOneAhead(t *testing.T) {
	big, small := testBody(16<<20), testBody(8<<20)
	hold := newLineHold("/big", len(big)/2)
	line := &line{rate: 2 << 20, bodies: map[string][]byte{"/big": big, "/small": small}, hold: hold}
	server := origin(t, line)
	t.Cleanup(hold.open)
	classes := &download.Classes{}
	p, _ := waitingService(t, "yield-owner", nil, HTTPExecution{Classes: classes})
	app := appBinding(t, "app.exe")
	bg, bgOperation := submitAs(t, p, app, "big", requestOf(t, big, server.URL+"/big"))
	classes.Set(bgOperation, download.ClassBackground)
	execute(t, p)
	waitHeld(t, hold.reached, "the background download at the held offset")
	_, fgOperation := submitAs(t, p, app, "small", requestOf(t, small, server.URL+"/small"))
	classes.Raise(fgOperation)
	waitWord(t, p, app, bg, "pool:interactive")
}

// A job waiting for the running transfer of the same bytes says so [DL-R50].
func TestJoinedDownloadNamesTheSharedTransfer(t *testing.T) {
	body := testBody(8 << 20)
	line := &line{rate: 1 << 20, bodies: map[string][]byte{"/model": body}}
	server := origin(t, line)
	p, _ := waitingService(t, "shared-owner", nil, HTTPExecution{})
	a, b := appBinding(t, "app-a.exe"), appBinding(t, "app-b.exe")
	raw := requestOf(t, body, server.URL+"/model")
	ida, _ := submitAs(t, p, a, "model", raw)
	idb, _ := submitAs(t, p, b, "model", raw)
	execute(t, p)
	waitFor(t, "the transfer under way", 20*time.Second, func() bool { return line.total("/model") > 0 })
	// One of the two moves and the other waits for its bytes.
	end := time.Now().Add(20 * time.Second)
	for {
		wa, wb := waitingOf(t, p, a, ida), waitingOf(t, p, b, idb)
		if wa == "" && wb == "pool:shared" || wb == "" && wa == "pool:shared" {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("the two jobs read waiting %q and %q; want one moving and one pool:shared", wa, wb)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A job whose request waits for one of the host's six connections says so
// while it moves no byte [DL-R48].
func TestDownloadWaitingForAConnectionNamesTheHostLimit(t *testing.T) {
	bodies := map[string][]byte{}
	for i := range 7 {
		bodies["/f"+strconv.Itoa(i)] = testBody(4<<20 + i)
	}
	line := &line{rate: 512 << 10, bodies: bodies}
	server := origin(t, line)
	p, _ := waitingService(t, "limit-owner", func(r *download.Runner) { r.Workers = 8 }, HTTPExecution{})
	app := appBinding(t, "app.exe")
	var ids []api.RequestIdentity
	for i := range 7 {
		path := "/f" + strconv.Itoa(i)
		id, _ := submitAs(t, p, app, path[1:], requestOf(t, bodies[path], server.URL+path))
		ids = append(ids, id)
	}
	execute(t, p)
	end := time.Now().Add(20 * time.Second)
	for {
		limited := 0
		for _, id := range ids {
			if waitingOf(t, p, app, id) == "server:limit" {
				limited++
			}
		}
		if limited == 1 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%d of seven jobs at one host read server:limit; want the one beyond six", limited)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A host's Retry-After names the time it ends, for the refused job and for
// another job at that host [DL-R49, DL-R53].
func TestDownloadHeldByRetryAfterNamesTheTime(t *testing.T) {
	first, second := testBody(64<<10), testBody(64<<10)
	line := &line{rate: 64 << 20, refuse: "40", bodies: map[string][]byte{"/first": first, "/second": second}}
	server := origin(t, line)
	p, _ := waitingService(t, "retry-after-owner", nil, HTTPExecution{})
	app := appBinding(t, "app.exe")
	one, _ := submitAs(t, p, app, "first", requestOf(t, first, server.URL+"/first"))
	execute(t, p)
	word := waitWord(t, p, app, one, "server:wait:")
	line.mu.Lock()
	refused := line.refused
	line.mu.Unlock()
	checkUntil(t, word, refused.Add(40*time.Second))
	two, _ := submitAs(t, p, app, "second", requestOf(t, second, server.URL+"/second"))
	checkUntil(t, waitWord(t, p, app, two, "server:wait:"), refused.Add(40*time.Second))
}

// A job waiting out its retry backoff names the time of its next try
// [DL-R49].
func TestDownloadInBackoffNamesItsNextTry(t *testing.T) {
	body := testBody(64 << 10)
	var asked atomic.Int64
	server := origin(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		http.Error(w, "busy", http.StatusInternalServerError)
	}))
	p, _ := waitingService(t, "backoff-owner", nil, HTTPExecution{})
	app := appBinding(t, "app.exe")
	id, _ := submitAs(t, p, app, "flaky", requestOf(t, body, server.URL+"/flaky"))
	execute(t, p)
	word := waitWord(t, p, app, id, "backoff:retry:")
	at := untilOf(t, word)
	if wait := time.Until(at); wait < 3*time.Second || wait > 10*time.Minute {
		t.Fatalf("%s names a next try %s away; the backoff is at least %s", word, wait, download.RetryFloor)
	}
}

// Work held while the pool keeps its least size near the disk's floor names
// the disk [DL-R45, DL-R58].
func TestDownloadHeldNearTheDiskFloorNamesTheDisk(t *testing.T) {
	bodies := map[string][]byte{}
	for i := range 4 {
		bodies["/d"+strconv.Itoa(i)] = testBody(8<<20 + i)
	}
	line := &line{rate: 1 << 20, bodies: bodies}
	server := origin(t, line)
	p, _ := waitingService(t, "disk-owner", nil, HTTPExecution{SpaceAboveFloor: func(string) (int64, bool) { return 1 << 20, true }})
	app := appBinding(t, "app.exe")
	var ids []api.RequestIdentity
	for i := range 4 {
		path := "/d" + strconv.Itoa(i)
		id, _ := submitAs(t, p, app, path[1:], requestOf(t, bodies[path], server.URL+path))
		ids = append(ids, id)
	}
	execute(t, p)
	end := time.Now().Add(20 * time.Second)
	for {
		disk := 0
		for _, id := range ids {
			if waitingOf(t, p, app, id) == "pool:disk" {
				disk++
			}
		}
		if disk == 1 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("%d of four jobs read pool:disk; want the one beyond the pool's three", disk)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A download that waits for another job of its set names the dependency
// [JOB-Y3].
func TestDownloadAfterAnotherNamesTheDependency(t *testing.T) {
	first, second := testBody(8<<20), testBody(64<<10)
	line := &line{rate: 1 << 20, bodies: map[string][]byte{"/first": first, "/second": second}}
	server := origin(t, line)
	p, _ := waitingService(t, "after-owner", nil, HTTPExecution{})
	app := appBinding(t, "app.exe")
	bound := p.BindBinding(app)
	window, err := bound.GetHistoryWindow()
	if err != nil {
		t.Fatal(err)
	}
	ida := api.RequestIdentity{Key: "first", HistoryEpoch: window.HistoryEpoch}
	idb := api.RequestIdentity{Key: "second", HistoryEpoch: window.HistoryEpoch}
	set, err := bound.SubmitSet(api.JobSet{Members: []api.SetMember{
		{Submission: api.Submission{Identity: ida, Kind: download.Kind, Spec: requestOf(t, first, server.URL+"/first")}},
		{Submission: api.Submission{Identity: idb, Kind: download.Kind, Spec: requestOf(t, second, server.URL+"/second")}, After: []string{"member:1"}},
	}})
	if err != nil || set.Outcome != api.AcceptanceOutcomeAccepted {
		t.Fatalf("SubmitSet: %+v %v", set, err)
	}
	execute(t, p)
	waitFor(t, "the first download under way", 20*time.Second, func() bool { return line.total("/first") > 0 })
	waitWord(t, p, app, idb, "dependency")
}

func untilOf(t *testing.T, word string) time.Time {
	t.Helper()
	i := strings.LastIndexByte(word, ':')
	seconds, err := strconv.ParseInt(word[i+1:], 10, 64)
	if err != nil {
		t.Fatalf("%q names no time: %v", word, err)
	}
	return time.Unix(seconds, 0)
}

func checkUntil(t *testing.T, word string, want time.Time) {
	t.Helper()
	if got := untilOf(t, word); got.Sub(want).Abs() > 2*time.Second {
		t.Fatalf("%s names %s; the host asked until %s", word, got.Format(time.TimeOnly), want.Format(time.TimeOnly))
	}
}
