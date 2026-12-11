package serve

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	api "github.com/openabstractions/abstraction-job/go/abstraction/job/acceptance"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// [DL-R58] With work waiting on origins that throttle each connection, the
// served download service's job pool grows past its first three jobs while
// each added job raises the total throughput, and stays within PoolMax.
//
// The pool measures over its production window, and each job runs for four
// windows. A job added on a loaded machine starts late, and a window of a few
// hundred milliseconds then read the step as bringing nothing and held the
// pool for poolHold, longer than the whole test.
func TestHTTPExecutionJobPoolGrowsWithTheThroughput(t *testing.T) {
	const jobs, size, rate = 12, 2 << 20, 256 << 10
	var open, peak atomic.Int32
	configureRunner = fastRunner
	t.Cleanup(func() { configureRunner = func(*download.Runner) {} })
	p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "pool-owner", HTTPExecution{NetworkCost: noCostSource})
	if err != nil {
		t.Fatal(err)
	}
	app := appBinding(t, "app.exe")
	bodies := make([][]byte, jobs)
	ids := make([]api.RequestIdentity, jobs)
	for i := range jobs {
		body := testBody(size)
		body[0] = byte(i) // a digest of its own, so no two jobs coalesce
		bodies[i] = body
		// Each origin is a host of its own, so the per-host cap (DL-R48)
		// leaves the pool's size the only bound.
		origin := &perConnection{body: body, rate: rate}
		counted := poolOrigin{origin: origin, open: &open, peak: &peak}
		server := httptest.NewServer(counted)
		t.Cleanup(server.Close)
		ids[i], _ = submitAs(t, p, app, fmt.Sprintf("file-%d", i), requestOf(t, body, server.URL+"/file"))
	}
	execute(t, p)
	waitFor(t, "every download", 120*time.Second, func() bool {
		for _, id := range ids {
			if stateAs(t, p, app, id).State.String() != "complete" {
				return false
			}
		}
		return true
	})
	for i, id := range ids {
		if !bytes.Equal(resultAs(t, p, app, id), bodies[i]) {
			t.Fatalf("download %d differs", i)
		}
	}
	got := peak.Load()
	if got <= download.PoolMin+1 || got > download.PoolMax {
		t.Fatalf("%d downloads ran at once; the pool should grow past %d and stay within %d", got, download.PoolMin, download.PoolMax)
	}
	t.Logf("peak %d downloads at once", got)
}

// poolOrigin counts the requests open across every origin it wraps.
type poolOrigin struct {
	origin     *perConnection
	open, peak *atomic.Int32
}

func (c poolOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := c.open.Add(1)
	defer c.open.Add(-1)
	for p := c.peak.Load(); now > p && !c.peak.CompareAndSwap(p, now); p = c.peak.Load() {
	}
	c.origin.ServeHTTP(w, r)
}
