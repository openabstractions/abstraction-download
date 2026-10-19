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

// lastByte is when the origin sent path's last byte.
func (l *line) lastByte(path string) time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	var last time.Time
	for _, c := range l.chunks {
		if c.path == path && c.at.After(last) {
			last = c.at
		}
	}
	return last
}

type etaSample struct {
	at   time.Time
	done int64
	eta  time.Duration
}

// etaError is how far a sample's ETA is from the time the transfer then
// took, as a share of that time.
func etaError(s etaSample, end time.Time) float64 {
	actual := end.Sub(s.at)
	return (s.eta - actual).Abs().Seconds() / actual.Seconds()
}

// A large file fetched in segments over a throttled line shows an ETA within
// 15% of the time the rest takes, from its first 10% on, across a change of
// the line's rate halfway through [DL-R59]. After the change the reference is
// the time the transfer then took. Before it, the reference is the time the
// rest takes at the line's rate then in force, since no estimate knows a
// later change. The 5 s after the change, the window the rate is smoothed
// over, are reported and kept out of the bound, and so is the last 5% of
// bytes, under a second at these rates.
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
	end := line.lastByte("/large")
	checked, worst, worstIn := 0, 0.0, 0.0
	for _, s := range samples {
		if s.done < size/10 || s.done > size*95/100 {
			continue
		}
		if s.at.Sub(started) >= 4*time.Second && s.eta == 0 {
			t.Fatalf("no ETA at %s with %d of %d bytes", s.at.Sub(started), s.done, size)
		}
		if s.eta == 0 {
			continue
		}
		e := etaError(s, end)
		if s.at.Before(changed) {
			ahead := time.Duration(float64(size-s.done) / before * float64(time.Second))
			e = (s.eta - ahead).Abs().Seconds() / ahead.Seconds()
		} else if s.at.Before(changed.Add(download.RateWindow)) {
			worstIn = max(worstIn, e)
			continue
		}
		checked++
		worst = max(worst, e)
		if e > 0.15 {
			t.Errorf("at %s, %d%% done, the ETA read %s (%.0f%% off; the transfer took %s more)",
				s.at.Sub(started).Round(100*time.Millisecond), s.done*100/size, s.eta.Round(100*time.Millisecond), 100*e, end.Sub(s.at).Round(100*time.Millisecond))
		}
	}
	if checked < 50 {
		t.Fatalf("only %d samples were checked", checked)
	}
	t.Logf("%d samples over %s: worst ETA error %.1f%%; %.1f%% within the 5 s after the rate change",
		checked, end.Sub(started).Round(100*time.Millisecond), 100*worst, 100*worstIn)
}

// A download paused for interactive work shows its ETA again as soon as it
// resumes, from the rate it had: a pause does not start the measurement over
// [DL-R59].
func TestHTTPExecutionETACarriesAcrossAPause(t *testing.T) {
	const rate = 4 << 20
	big, small := testBody(32<<20), testBody(8<<20)
	line := &line{rate: rate, bodies: map[string][]byte{"/big": big, "/small": small}}
	server := origin(t, line)
	classes := &download.Classes{}
	p, live := waitingService(t, "pause-eta-owner", nil, HTTPExecution{Classes: classes})
	app := appBinding(t, "app.exe")
	bg, bgOperation := submitAs(t, p, app, "big", requestOf(t, big, server.URL+"/big"))
	classes.Set(bgOperation, download.ClassBackground)
	execute(t, p)
	waitFor(t, "an ETA for the background download", testWait(t), func() bool {
		pr, ok := live.Progress(bgOperation)
		return ok && pr.ETA > 0 && pr.Done >= 16<<20
	})
	fg, fgOperation := submitAs(t, p, app, "small", requestOf(t, small, server.URL+"/small"))
	classes.Raise(fgOperation)
	waitFor(t, "the interactive download", testWait(t), func() bool { return stateAs(t, p, app, fg).State.String() == "complete" })
	waitFor(t, "the background download moving again", testWait(t), func() bool {
		if pr, _ := live.Progress(bgOperation); pr.Moving {
			return true
		}
		// A loaded machine can send the rest of the background download
		// before the interactive one pauses it; nothing then resumes.
		if stateAs(t, p, app, bg).State.String() == "complete" {
			t.Fatalf("the background download finished before the interactive one paused it; %d of %d bytes sent", line.total("/big"), len(big))
		}
		return false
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
	end := line.lastByte("/big")
	for _, s := range samples {
		if s.eta == 0 {
			t.Fatalf("%s after the resume the background download shows no ETA", s.at.Sub(resumed).Round(10*time.Millisecond))
		}
		if e := etaError(s, end); e > 0.15 {
			t.Errorf("%s after the resume the ETA read %s and the transfer took %s more (%.0f%% off)",
				s.at.Sub(resumed).Round(10*time.Millisecond), s.eta.Round(100*time.Millisecond), end.Sub(s.at).Round(100*time.Millisecond), 100*e)
		}
	}
}
