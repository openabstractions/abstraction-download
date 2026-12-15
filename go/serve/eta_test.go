package serve

import (
	"testing"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
)

func (l *line) setRate(rate int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.rate = rate
}

type etaSample struct {
	at   time.Time
	done int64
	eta  time.Duration
}

// A large file fetched in segments over a throttled line shows an ETA from
// its first 10% on, across a change of the line's rate halfway through.
// The 15% bound on that ETA is TestLiveETAStaysWithinBoundAcrossARateChange
// in the download package, on an injected clock; this run proves the
// segments feed the meter the ETA comes from.
func TestHTTPExecutionETAStaysWithinBoundAcrossARateChange(t *testing.T) {
	const size, before, after = 64 << 20, 4 << 20, 5 << 19
	body := testBody(size)
	line := &line{rate: before, bodies: map[string][]byte{"/large": body}}
	server := origin(t, line)
	// A scaled-down large file: segments start at 16 MiB here, as they do at
	// 256 MiB on the person's machine [DL-R55].
	p, live := waitingService(t, "eta-owner", func(r *download.Runner) { r.SegmentFloor = 16 << 20 }, HTTPExecution{})
	app := appBinding(t, "app.exe")
	id, operation := submitAs(t, p, app, "large", requestOf(t, body, server.URL+"/large"))
	execute(t, p)
	var (
		samples []etaSample
		changed time.Time
		started time.Time
	)
	deadline := time.Now().Add(testWait(t))
	for {
		now := time.Now()
		if sent := line.total("/large"); sent > 0 && started.IsZero() {
			started = now
		} else if changed.IsZero() && sent >= size/2 {
			line.setRate(after)
			changed = now
		}
		pr, ok := live.Progress(operation)
		if ok && pr.Total == size {
			samples = append(samples, etaSample{at: now, done: pr.Done, eta: pr.ETA})
		}
		// The runner forgets a job's meter when the job ends, often between
		// two samples: a meter gone after samples were taken is the end.
		if (ok && pr.Done >= size) || (!ok && len(samples) > 0) {
			break
		}
		if now.After(deadline) {
			t.Fatalf("the transfer was still running at the test's deadline: %+v, %d of %d bytes sent", pr, line.total("/large"), size)
		}
		time.Sleep(100 * time.Millisecond)
	}
	waitFor(t, "the download", testWait(t), func() bool { return stateAs(t, p, app, id).State.String() == "complete" })
	checked := 0
	for _, s := range samples {
		if s.done < size/10 || s.done > size*95/100 || s.at.Sub(started) < 4*time.Second ||
			(s.at.After(changed) && s.at.Before(changed.Add(download.RateWindow))) {
			continue
		}
		checked++
		if s.eta == 0 {
			t.Fatalf("no ETA at %s with %d of %d bytes", s.at.Sub(started), s.done, size)
		}
	}
	if checked < 20 {
		t.Fatalf("only %d samples were checked", checked)
	}
}

// A download paused for interactive work shows its ETA again as soon as it
// resumes. The 15% bound on that ETA is TestLiveETACarriesAcrossAPause
// in the download package, on an injected clock.
func TestHTTPExecutionETACarriesAcrossAPause(t *testing.T) {
	const rate = 4 << 20
	big, small := testBody(32<<20), testBody(8<<20)
	// The line holds the background download halfway until its client lets
	// go, which is the pause the interactive download causes.
	hold := newLineHold("/big", len(big)/2)
	line := &line{rate: rate, bodies: map[string][]byte{"/big": big, "/small": small}, hold: hold}
	server := origin(t, line)
	t.Cleanup(hold.open)
	classes := &download.Classes{}
	p, live := waitingService(t, "pause-eta-owner", nil, HTTPExecution{Classes: classes})
	app := appBinding(t, "app.exe")
	bg, bgOperation := submitAs(t, p, app, "big", requestOf(t, big, server.URL+"/big"))
	classes.Set(bgOperation, download.ClassBackground)
	execute(t, p)
	waitFor(t, "an ETA for the background download at the held offset", testWait(t), func() bool {
		select {
		case <-hold.reached:
		default:
			return false
		}
		pr, ok := live.Progress(bgOperation)
		return ok && pr.ETA > 0
	})
	fg, fgOperation := submitAs(t, p, app, "small", requestOf(t, small, server.URL+"/small"))
	classes.Raise(fgOperation)
	waitHeld(t, hold.dropped, "the background download pausing")
	hold.open()
	waitFor(t, "the interactive download", testWait(t), func() bool { return stateAs(t, p, app, fg).State.String() == "complete" })
	waitFor(t, "the background download moving again", testWait(t), func() bool {
		pr, _ := live.Progress(bgOperation)
		return pr.Moving || stateAs(t, p, app, bg).State.String() == "complete"
	})
	resumed := time.Now()
	var samples []etaSample
	for time.Since(resumed) < 2*time.Second {
		if pr, ok := live.Progress(bgOperation); ok && pr.Done < pr.Total {
			samples = append(samples, etaSample{at: time.Now(), done: pr.Done, eta: pr.ETA})
		}
		time.Sleep(100 * time.Millisecond)
	}
	waitFor(t, "the background download", testWait(t), func() bool {
		pr, ok := live.Progress(bgOperation)
		return !ok || pr.Done >= pr.Total
	})
	for _, s := range samples {
		if s.eta == 0 {
			t.Fatalf("%s after the resume the background download shows no ETA", s.at.Sub(resumed).Round(10*time.Millisecond))
		}
	}
}
