package download

import (
	"testing"
	"time"
)

// The rate is the bytes of the last 5 s of transfer time, shown once 3 s
// exist; a pause stops the clock, so the rate and ETA carry on when the
// transfer resumes.
func TestLiveRateIsSmoothedOverTransferTime(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	live := &LiveDownloads{now: func() time.Time { return now }}
	m := live.begin("job", 0, 100<<20)
	step := func(d time.Duration, perSecond int64) {
		for end := now.Add(d); now.Before(end); {
			now = now.Add(100 * time.Millisecond)
			m.add(perSecond / 10)
		}
	}
	step(2*time.Second, 1<<20)
	if p, _ := live.Progress("job"); p.Rate != 0 || p.ETA != 0 {
		t.Fatalf("a rate after 2 s of transfer: %+v", p)
	}
	step(2*time.Second, 1<<20)
	p, _ := live.Progress("job")
	if p.Rate < 1<<20*95/100 || p.Rate > 1<<20*105/100 || p.ETA < 95*time.Second || p.ETA > 97*time.Second {
		t.Fatalf("after 4 s at 1 MiB/s: %+v", p)
	}
	// Five seconds at 2 MiB/s replace the window.
	step(5*time.Second, 2<<20)
	if p, _ := live.Progress("job"); p.Rate < 2<<20*95/100 || p.Rate > 2<<20*105/100 {
		t.Fatalf("after 5 s at 2 MiB/s the rate reads %d", p.Rate)
	}
	// A minute's pause, then the transfer resumes from what it proved.
	m.stop(now)
	done := m.read(now).Done
	now = now.Add(time.Minute)
	m = live.begin("job", done, 0)
	p, _ = live.Progress("job")
	if p.Rate < 2<<20*95/100 || p.ETA == 0 || p.Total != 100<<20 {
		t.Fatalf("after a pause the rate starts over: %+v", p)
	}
	step(time.Second, 2<<20)
	if p, _ := live.Progress("job"); p.Rate < 2<<20*95/100 || p.Rate > 2<<20*105/100 {
		t.Fatalf("a second after the resume the rate reads %d", p.Rate)
	}
	live.end("job")
	if _, ok := live.Progress("job"); ok {
		t.Fatal("an ended job keeps its progress")
	}
}

// A large transfer's ETA is within 15% of the time the rest takes, from its
// first 10% on, across a change of the line's rate halfway through.
// The meter reads an injected clock, and bytes arrive at exactly
// the line's rate on that clock, so the reference times are exact. After the
// change the reference is the time the transfer then took; before it, the
// time the rest takes at the rate then in force. The RateWindow after the
// change and the last 5% of bytes are left out of the bound.
func TestLiveETAStaysWithinBoundAcrossARateChange(t *testing.T) {
	const size, before, after = 64 << 20, 4 << 20, 5 << 19
	const tick = 10 * time.Millisecond
	now := time.Unix(1_000_000, 0)
	live := &LiveDownloads{now: func() time.Time { return now }}
	m := live.begin("job", 0, size)
	type sample struct {
		at   time.Time
		done int64
		eta  time.Duration
	}
	var (
		samples []sample
		changed time.Time
		sent    int64
	)
	start := now
	for i := 0; sent < size; i++ {
		rate := int64(before)
		if !changed.IsZero() {
			rate = after
		}
		n := min(rate*int64(tick)/int64(time.Second), size-sent)
		now = now.Add(tick)
		m.add(n)
		sent += n
		if changed.IsZero() && sent >= size/2 {
			changed = now
		}
		if i%10 == 9 {
			p, _ := live.Progress("job")
			samples = append(samples, sample{at: now, done: p.Done, eta: p.ETA})
		}
	}
	end := now
	checked := 0
	for _, s := range samples {
		if s.done < size/10 || s.done > size*95/100 {
			continue
		}
		if s.at.Sub(start) >= RateWarmup+time.Second && s.eta == 0 {
			t.Fatalf("no ETA at %s with %d of %d bytes", s.at.Sub(start), s.done, size)
		}
		if s.eta == 0 {
			continue
		}
		reference := end.Sub(s.at)
		if s.at.Before(changed) {
			reference = time.Duration(float64(size-s.done) / before * float64(time.Second))
		} else if s.at.Before(changed.Add(RateWindow)) {
			continue
		}
		checked++
		if e := (s.eta - reference).Abs().Seconds() / reference.Seconds(); e > 0.15 {
			t.Errorf("at %s, %d%% done, the ETA read %s; the rest took %s (%.0f%% off)",
				s.at.Sub(start), s.done*100/size, s.eta, reference, 100*e)
		}
	}
	if checked < 50 {
		t.Fatalf("only %d samples were checked", checked)
	}
}

// A transfer paused for interactive work shows its ETA again as soon as it
// resumes, within 15% of the time the rest takes, from the rate it had: a
// pause does not start the measurement over. The meter reads an
// injected clock, and bytes arrive at exactly the line's rate on it.
func TestLiveETACarriesAcrossAPause(t *testing.T) {
	const size, rate = 32 << 20, 4 << 20
	const tick = 10 * time.Millisecond
	now := time.Unix(1_000_000, 0)
	live := &LiveDownloads{now: func() time.Time { return now }}
	m := live.begin("job", 0, size)
	var sent int64
	move := func(d time.Duration) {
		for end := now.Add(d); now.Before(end) && sent < size; {
			n := min(rate*int64(tick)/int64(time.Second), size-sent)
			now = now.Add(tick)
			m.add(n)
			sent += n
		}
	}
	move(4 * time.Second)
	m.stop(now)
	now = now.Add(2 * time.Second)
	m = live.begin("job", m.read(now).Done, 0)
	resumed := now
	type sample struct {
		at  time.Time
		eta time.Duration
	}
	var samples []sample
	for now.Sub(resumed) < 2*time.Second {
		p, _ := live.Progress("job")
		samples = append(samples, sample{at: now, eta: p.ETA})
		move(100 * time.Millisecond)
	}
	move(time.Hour)
	end := now
	for _, s := range samples {
		if s.eta == 0 {
			t.Fatalf("%s after the resume the transfer shows no ETA", s.at.Sub(resumed))
		}
		rest := end.Sub(s.at)
		if e := (s.eta - rest).Abs().Seconds() / rest.Seconds(); e > 0.15 {
			t.Errorf("%s after the resume the ETA read %s and the rest took %s (%.0f%% off)", s.at.Sub(resumed), s.eta, rest, 100*e)
		}
	}
}

// A request waiting at a host names the wait only while none of its job's
// requests moves bytes [DL-R60].
func TestLiveHostWaitShowsOnlyWhileNothingMoves(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	live := &LiveDownloads{now: func() time.Time { return now }}
	m := live.begin("job", 0, 0)
	live.hold("job", WaitHostLimit)
	if got := live.Waiting("job"); got != WaitHostLimit {
		t.Fatalf("a job moving nothing reads %q", got)
	}
	m.add(1 << 10)
	if got := live.Waiting("job"); got != "" {
		t.Fatalf("a job moving bytes reads %q", got)
	}
	now = now.Add(2 * time.Second)
	if got := live.Waiting("job"); got != WaitHostLimit {
		t.Fatalf("a job quiet for 2 s reads %q", got)
	}
	live.setWords(map[string]string{"job": "pool:ahead:2"})
	if got := live.Waiting("job"); got != "pool:ahead:2" {
		t.Fatalf("the scheduler's word reads %q", got)
	}
}

// A look's orphan read can meet a paused job's lease still held, and the job
// can leave the running set before the look uses that read. The look keeps
// the job's meter and its pause word, so the resumed transfer shows its ETA
// at once [DL-R59, DL-R60]. A later look that neither lists nor runs the job
// forgets it.
func TestALookKeepsTheMeterOfAJobThatLeftAfterTheOrphanRead(t *testing.T) {
	now := time.Unix(1_000_000, 0)
	live := &LiveDownloads{now: func() time.Time { return now }}
	r := &Runner{Live: live}
	m := live.begin("bg", 0, 100<<20)
	for range 40 {
		now = now.Add(100 * time.Millisecond)
		m.add(1 << 20 / 10)
	}
	m.stop(now)
	r.noteWaits(nil, nil, map[string]bool{"bg": true}, nil, false)
	if p, ok := live.Progress("bg"); !ok || p.ETA == 0 {
		t.Fatalf("the paused job's progress after the look: %+v, %v", p, ok)
	}
	if got := live.Waiting("bg"); got != WaitInteractive {
		t.Fatalf("the paused job reads waiting %q", got)
	}
	r.noteWaits(nil, nil, nil, nil, false)
	if _, ok := live.Progress("bg"); ok {
		t.Fatal("a job no look lists or runs keeps its meter")
	}
}
