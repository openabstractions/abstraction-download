package download

import (
	"testing"
	"time"
)

// The rate is the bytes of the last 5 s of transfer time, shown once 3 s
// exist; a pause stops the clock, so the rate and ETA carry on when the
// transfer resumes [DL-R59].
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
