package serve

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	job "github.com/openabstractions/abstraction-job/go"
	"github.com/openabstractions/abstraction-job/go/acceptanceprovider"
)

// lineOrigin is an origin behind one line of rate bytes per second, shared
// by every connection, that honours ranges and counts every byte it sent.
type lineOrigin struct {
	body []byte
	rate int64
	mu   sync.Mutex
	next time.Time
	sent atomic.Int64
}

func (o *lineOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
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
	for at := from; at < end; {
		n := min(end-at, 16<<10)
		o.mu.Lock()
		slot := time.Now()
		if o.next.After(slot) {
			slot = o.next
		}
		o.next = slot.Add(time.Duration(int64(n) * int64(time.Second) / o.rate))
		o.mu.Unlock()
		time.Sleep(time.Until(slot))
		written, err := w.Write(o.body[at : at+n])
		o.sent.Add(int64(written))
		if err != nil {
			return
		}
		w.(http.Flusher).Flush()
		at += n
	}
}

// rebootRunner is the runner both the killed child and the restarted service
// use: checkpoints on the persistence interval alone, and for the segmented
// case segments from any size.
func rebootRunner(interval time.Duration, segmented bool) func(*download.Runner) {
	return func(r *download.Runner) {
		r.PersistInterval = interval
		r.PersistEvery = 1 << 40
		r.LeaseTTL = 2 * time.Second
		if segmented {
			r.SegmentFloor = 1
			r.SegmentWindow = 200 * time.Millisecond
		} else {
			r.Connections = 1
		}
	}
}

// TestHTTPExecutionRebootChild is the service process a parent kills
// mid-transfer, as a reboot would.
func TestHTTPExecutionRebootChild(t *testing.T) {
	root := os.Getenv("OA_SERVE_REBOOT_ROOT")
	if root == "" {
		return
	}
	interval, err := time.ParseDuration(os.Getenv("OA_SERVE_REBOOT_INTERVAL"))
	if err != nil {
		t.Fatal(err)
	}
	configureRunner = rebootRunner(interval, os.Getenv("OA_SERVE_REBOOT_SEGMENTED") == "1")
	p, err := acceptanceprovider.OpenWithExecutor(root, "reboot-owner", HTTPExecution{NetworkCost: noCostSource})
	if err != nil {
		t.Fatal(err)
	}
	_ = p.Execute(context.Background())
	t.Fatal("execution returned before the parent killed this process")
}

// A service killed mid-transfer, as a reboot kills it, loses at most one
// persistence interval of bytes: after the restart the origin sends again no
// more than it sends in one interval, beyond what the buffers of the open
// connections held and a checkpoint takes to write. Both the single stream and adaptive segments keep what
// they synced on the interval (DL-R39, DL-R34).
//
// A checkpoint's write takes longer on a loaded machine, and the bytes that
// arrive meanwhile are lost with the interval. The parent watches the
// record's checkpoints while the child runs; the longest gap past the
// interval is that write time, and the bound takes it at the line's rate. The
// shortest gap shows the checkpoints keep to the interval, so a slower
// checkpoint schedule cannot pass as a slow machine. The connection buffers
// are what the origin sent and the killed child never wrote: a child starved
// of CPU leaves more in them than 128 KiB a connection, and the partial file
// it leaves says how much it wrote.
func TestHTTPExecutionRebootLosesAtMostOneInterval(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns and kills a service process")
	}
	for _, c := range []struct {
		name        string
		size        int
		rate        int64
		interval    time.Duration
		connections int64
		segmented   bool
	}{
		{name: "single-stream", size: 4 << 20, rate: 1 << 20, interval: 250 * time.Millisecond, connections: 1},
		{name: "segments", size: 32 << 20, rate: 8 << 20, interval: 100 * time.Millisecond, connections: download.HostConnections, segmented: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			body := testBody(c.size)
			origin := &lineOrigin{body: body, rate: c.rate}
			server := httptest.NewServer(origin)
			defer server.Close()
			root := t.TempDir()
			p, err := acceptanceprovider.OpenWithExecutor(root, "reboot-owner", HTTPExecution{NetworkCost: noCostSource})
			if err != nil {
				t.Fatal(err)
			}
			app := appBinding(t, "app.exe")
			id, operation := submitAs(t, p, app, "model", requestOf(t, body, server.URL+"/model"))

			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			child := exec.Command(exe, "-test.run=^TestHTTPExecutionRebootChild$")
			child.Env = append(os.Environ(), "OA_SERVE_REBOOT_ROOT="+root, "OA_SERVE_REBOOT_INTERVAL="+c.interval.String())
			if c.segmented {
				child.Env = append(child.Env, "OA_SERVE_REBOOT_SEGMENTED=1")
			}
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}
			var (
				checkpointed       = int64(-1)
				lastCheckpoint     time.Time
				shortest, longest  time.Duration
				checkpointsWatched int
			)
			waitFor(t, "the transfer under way", 60*time.Second, func() bool {
				if done := stateAs(t, p, app, id).Progress.Done; done != checkpointed {
					now := time.Now()
					if checkpointed > 0 {
						gap := now.Sub(lastCheckpoint)
						if checkpointsWatched == 0 || gap < shortest {
							shortest = gap
						}
						longest = max(longest, gap)
						checkpointsWatched++
					}
					if done > 0 {
						lastCheckpoint = now
					}
					checkpointed = done
				}
				return origin.sent.Load() >= int64(c.size)*2/5
			})
			if !lastCheckpoint.IsZero() {
				longest = max(longest, time.Since(lastCheckpoint))
			}
			if err := child.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			child.Wait()
			before := origin.sent.Load()
			done := stateAs(t, p, app, id).Progress.Done
			written := writtenBy(t, root, operation, body)

			configureRunner = rebootRunner(c.interval, c.segmented)
			t.Cleanup(func() { configureRunner = func(*download.Runner) {} })
			execute(t, p)
			waitFor(t, "completion after the restart", 60*time.Second, func() bool {
				s := stateAs(t, p, app, id)
				if s.State.String() == "failed" || s.State.String() == "cancelled" {
					t.Fatalf("operation ended %s: %+v", s.State, s.Failure)
				}
				return s.State.String() == "complete"
			})
			got := resultAs(t, p, app, id)
			if !bytes.Equal(got, body) || sha256.Sum256(got) != sha256.Sum256(body) {
				t.Fatalf("result differs: %d bytes", len(got))
			}
			resent := origin.sent.Load() - int64(c.size)
			interval := c.rate * int64(c.interval) / int64(time.Second)
			buffers := max((c.connections+1)*(128<<10), before-written)
			late := max(0, longest-c.interval)
			writing := c.rate * int64(late) / int64(time.Second)
			t.Logf("killed after %d bytes sent, %d written and %d checkpointed; %d bytes sent again; one interval is %d bytes; checkpoint gaps %s to %s over %d", before, written, done, resent, interval, shortest, longest, checkpointsWatched)
			if checkpointsWatched > 0 && shortest > 2*c.interval {
				t.Fatalf("the shortest gap between checkpoints was %s; the interval is %s", shortest, c.interval)
			}
			if resent > interval+buffers+writing {
				t.Fatalf("the restart fetched %d bytes again; one persistence interval is %d bytes (+%d of connection buffers, +%d while a checkpoint wrote %s late)", resent, interval, buffers, writing, late)
			}
		})
	}
}

// writtenBy counts the bytes of body the killed child left in the job's
// partial file, in 4 KiB blocks. The partial is allocated at full size, and a
// block the child never wrote reads as zeros.
func writtenBy(t *testing.T, root, operation string, body []byte) int64 {
	t.Helper()
	store, err := job.NewFileStore(root)
	if err != nil {
		t.Fatal(err)
	}
	rec, err := store.Load(operation)
	if err != nil {
		t.Fatal(err)
	}
	spec, err := download.SpecOf(rec)
	if err != nil {
		t.Fatal(err)
	}
	partial, _, err := download.LocalSink(store, operation, spec.Sink)
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(partial)
	if err != nil {
		t.Fatal(err)
	}
	const block = 4 << 10
	var n int64
	for at := 0; at < len(body) && at < len(got); at += block {
		end := min(at+block, len(body), len(got))
		if bytes.Equal(got[at:end], body[at:end]) {
			n += int64(end - at)
		}
	}
	return n
}
