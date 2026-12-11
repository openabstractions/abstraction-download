package serve

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// perConnection is an origin that throttles each request on its own, as a
// CDN serving a 20 GB model throttles each connection, and honours ranges.
type perConnection struct {
	body []byte
	rate int
	open atomic.Int32
	peak atomic.Int32
}

func (o *perConnection) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := o.open.Add(1)
	// A request stops counting when the client closes its connection, as a
	// cut range does, even while this handler has not yet noticed.
	var closed sync.Once
	stop := func() { closed.Do(func() { o.open.Add(-1) }) }
	defer stop()
	go func() { <-r.Context().Done(); stop() }()
	for p := o.peak.Load(); now > p && !o.peak.CompareAndSwap(p, now); p = o.peak.Load() {
	}
	from, end := 0, len(o.body)
	if spec, ok := strings.CutPrefix(r.Header.Get("Range"), "bytes="); ok {
		first, last, _ := strings.Cut(spec, "-")
		from, _ = strconv.Atoi(first)
		if last != "" {
			n, _ := strconv.Atoi(last)
			end = min(n+1, end)
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", from, end-1, len(o.body)))
		w.Header().Set("Content-Length", strconv.Itoa(end-from))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.Itoa(len(o.body)))
	}
	began := time.Now()
	for at := from; at < end; {
		n := min(end-at, 64<<10)
		time.Sleep(time.Until(began.Add(time.Duration(at-from+n) * time.Second / time.Duration(o.rate))))
		if _, err := w.Write(o.body[at : at+n]); err != nil {
			return
		}
		at += n
	}
}

// The 20 GB case scaled down: on an origin that throttles each connection,
// the served download fetches an artifact past the segment floor in adaptive
// segments at least twice as fast as one stream can, and the bytes verify
// [DL-R55]. One stream of this origin cannot beat size/rate, which is the
// bound the elapsed time is held to.
func TestHTTPExecutionAdaptiveSegmentsBeatOneStream(t *testing.T) {
	const rate = 2 << 20
	body := testBody(32 << 20)
	origin := &perConnection{body: body, rate: rate}
	server := httptest.NewServer(origin)
	defer server.Close()
	configureRunner = func(r *download.Runner) {
		fastRunner(r)
		r.SegmentFloor = 1
		r.SegmentWindow = 200 * time.Millisecond
	}
	t.Cleanup(func() { configureRunner = func(*download.Runner) {} })
	p, err := acceptanceprovider.OpenWithExecutor(t.TempDir(), "segments-owner", HTTPExecution{NetworkCost: noCostSource})
	if err != nil {
		t.Fatal(err)
	}
	app := appBinding(t, "app.exe")
	id, _ := submitAs(t, p, app, "model", requestOf(t, body, server.URL+"/model"))
	began := time.Now()
	execute(t, p)
	waitFor(t, "the segmented download", 60*time.Second, func() bool {
		return stateAs(t, p, app, id).State.String() == "complete"
	})
	took := time.Since(began)
	if !bytes.Equal(resultAs(t, p, app, id), body) {
		t.Fatal("the result differs from the origin's bytes")
	}
	oneStream := time.Duration(len(body)) * time.Second / rate
	if took > oneStream/2 {
		t.Fatalf("took %s; one stream of this origin takes at least %s", took, oneStream)
	}
	if peak := origin.peak.Load(); peak < 5 || peak > download.HostConnections {
		t.Fatalf("%d requests were open at once; the count should grow to the host cap of %d", peak, download.HostConnections)
	}
	t.Logf("adaptive segments took %s; one stream takes at least %s (%.1fx); peak %d connections",
		took, oneStream, float64(oneStream)/float64(took), origin.peak.Load())
}
