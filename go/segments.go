package download

import (
	"errors"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// Adaptive segments [DL-R55]. An artifact of Runner.SegmentFloor bytes or
// more, on sources that serve ranges, is fetched by a count of connections
// that starts at segmentsStart and grows by one each Runner.SegmentWindow
// while the bytes landed per window rise by segmentGain percent, up to
// segmentsMax and never past what the per-host cap lets the serving hosts
// carry (DL-R48). A step that did not raise the rate is taken back and the
// count then holds. When no range is left to start, a free connection splits
// the range still arriving with the largest remainder at its midpoint and
// fetches the second half.
const (
	// DefaultSegmentFloor is the smallest artifact fetched in adaptive
	// segments when Runner.SegmentFloor is zero.
	DefaultSegmentFloor int64 = 256 << 20
	// DefaultSegmentWindow is one throughput measurement when
	// Runner.SegmentWindow is zero.
	DefaultSegmentWindow = 2 * time.Second
)

var (
	// minSplit is the least either half of a split range keeps.
	minSplit int64 = 1 << 20
	// segmentTrace, when set by a test, learns each count the controller sets.
	segmentTrace func(count int)
)

const (
	segmentsStart = 4
	segmentsMax   = 16
	// segmentGain is the rise in the landed rate, in percent, that keeps the
	// count growing.
	segmentGain = 5
)

// errRangeCut ends a range's copy at an end the owner moved earlier. It is no
// failure: the bytes up to the new end arrived, and the rest belongs to
// another connection.
var errRangeCut = errors.New("download: range cut short for another connection")

// RangeCut is a range's current end while it arrives. The owner may move it
// earlier, to the midpoint of what is still to come, and hand the rest to
// another connection [DL-R55]. A fetcher writing through copyRange stops at
// it; at is how far the range has been written.
type RangeCut struct {
	mu      sync.Mutex
	at, end int64
}

func newRangeCut(r job.Range) *RangeCut { return &RangeCut{at: r.Start, end: r.End} }

// End is the range's current end.
func (c *RangeCut) End() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.end
}

func (c *RangeCut) remaining() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.end - c.at
}

// split moves the end to the midpoint of what is left, when each half keeps
// at least least bytes, and returns the half given away.
func (c *RangeCut) split(least int64) (job.Range, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	left := c.end - c.at
	if left < 2*least {
		return job.Range{}, false
	}
	mid := c.at + left/2
	rest := job.Range{Start: mid, End: c.end}
	c.end = mid
	return rest, true
}

// cutsRanges marks a RangeFetcher whose FetchRange writes through copyRange
// and so stops at a RangeCut. Only such fetchers' ranges are split.
type rangeCutter interface{ cutsRanges() }

func (HTTP) cutsRanges()       {}
func (File) cutsRanges()       {}
func (ProvenFile) cutsRanges() {}

// segmenter hands ranges to connections: the plan's ranges in order, then,
// when splitting is allowed, the second half of the range still arriving with
// the largest remainder.
type segmenter struct {
	mu       sync.Mutex
	todo     job.Ranges
	inflight []*RangeCut
	split    bool
	target   int
	running  int
}

// next is the range a connection fetches next, or false when it should end:
// nothing is left, or the count was lowered under the connections running.
func (s *segmenter) next() (job.Range, *RangeCut, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running > s.target {
		s.running--
		return job.Range{}, nil, false
	}
	if len(s.todo) > 0 {
		rng := s.todo[0]
		s.todo = s.todo[1:]
		cut := newRangeCut(rng)
		s.inflight = append(s.inflight, cut)
		return rng, cut, true
	}
	if s.split {
		var widest *RangeCut
		var most int64
		for _, c := range s.inflight {
			if left := c.remaining(); left > most {
				widest, most = c, left
			}
		}
		if widest != nil {
			if rng, ok := widest.split(minSplit); ok {
				cut := newRangeCut(rng)
				s.inflight = append(s.inflight, cut)
				return rng, cut, true
			}
		}
	}
	s.running--
	return job.Range{}, nil, false
}

// done forgets a range that ended.
func (s *segmenter) done(c *RangeCut) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.inflight = slices.DeleteFunc(s.inflight, func(x *RangeCut) bool { return x == c })
}

// setTarget sets the count and returns how many connections to start.
func (s *segmenter) setTarget(n int) (start int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.target = n
	if s.running < n {
		start = n - s.running
		s.running = n
	}
	return start
}

// segmentLimit is the most connections the serving sources' hosts carry:
// HostConnections for each distinct host, and segmentsMax in all.
func segmentLimit(serving []rangeSource) int {
	hosts := map[string]bool{}
	for _, s := range serving {
		key := s.src.Locator
		if u, err := url.Parse(s.src.Locator); err == nil && u.Host != "" {
			key = hostKey(u)
		}
		hosts[key] = true
	}
	return min(segmentsMax, HostConnections*max(1, len(hosts)))
}

// segmentControl measures the rate landed each window and moves the count:
// up by one while the rate rises by segmentGain percent, back by one when the
// last step did not, and then it holds. spawn starts n more connections.
func segmentControl(done <-chan struct{}, window time.Duration, moved *atomic.Int64, s *segmenter, start, limit int, spawn func(n int)) {
	count := start
	if segmentTrace != nil {
		segmentTrace(count)
	}
	t := time.NewTicker(window)
	defer t.Stop()
	var before int64
	var rate int64
	last := time.Now()
	for {
		select {
		case <-done:
			return
		case <-t.C:
		}
		now := moved.Load()
		// The rate is per second of the time that passed: a busy machine
		// delivers ticks late, and a late tick's window holds more bytes.
		at := time.Now()
		elapsed := at.Sub(last)
		last = at
		got := int64(float64(now-before) / max(elapsed.Seconds(), 1e-9))
		before = now
		switch {
		case rate == 0:
			// The first window is the baseline the first step is held to.
		case got*100 < rate*(100+segmentGain):
			// The last step did not raise the rate: take it back and hold.
			if count > start {
				count--
				s.setTarget(count)
				if segmentTrace != nil {
					segmentTrace(count)
				}
			}
			return
		}
		rate = got
		if count >= limit {
			return
		}
		count++
		if n := s.setTarget(count); n > 0 {
			spawn(n)
		}
		if segmentTrace != nil {
			segmentTrace(count)
		}
	}
}

func (r *Runner) segmentFloor() int64 {
	if r.SegmentFloor > 0 {
		return r.SegmentFloor
	}
	return DefaultSegmentFloor
}

func (r *Runner) segmentWindow() time.Duration {
	if r.SegmentWindow > 0 {
		return r.SegmentWindow
	}
	return DefaultSegmentWindow
}

// cuttable reports whether every serving source's fetcher stops at a
// RangeCut, so its ranges may be split.
func cuttable(serving []rangeSource) bool {
	for _, s := range serving {
		if _, ok := s.rf.(rangeCutter); !ok {
			return false
		}
	}
	return len(serving) > 0
}
