package download

import (
	"context"
	"strconv"
	"sync"
	"time"
)

// Live status [DL-R59, DL-R60]. A record says how many bytes a download
// proved; the runner that moves them also knows how fast they arrive and
// what holds a job that waits. LiveDownloads keeps both in memory, per job, for the
// service's observation: a restart forgets them, and a download's rate is
// measured again from its next bytes.

// Rate smoothing [DL-R59].
const (
	// RateWindow is the time a download's rate is averaged over.
	RateWindow = 5 * time.Second
	// RateWarmup is how much transfer time a rate needs before an ETA is
	// shown.
	RateWarmup = 3 * time.Second
	// rateBucket is one slot of the rate's ring.
	rateBucket = 100 * time.Millisecond
	rateSlots  = int(RateWindow / rateBucket)
)

// Waiting words a download reports while the scheduler or a host holds it
// [DL-R60, abstraction-job JOB-A15]. A word with an argument appends it
// after one more colon.
const (
	// WaitAhead names how many downloads go before this one: the pool's
	// slots are taken [DL-R58]. Argument: the count.
	WaitAhead = "pool:ahead"
	// WaitInteractive is background work paused, or held, while a
	// download someone waits for runs or waits [DL-R46].
	WaitInteractive = "pool:interactive"
	// WaitDisk is work held while the pool keeps its least size because
	// the disk is near its floor [DL-R45, DL-R58].
	WaitDisk = "pool:disk"
	// WaitShared is a job waiting for the running transfer of the same
	// bytes, which it takes from the store when it ends [DL-R50].
	WaitShared = "pool:shared"
	// WaitHostLimit is a job whose requests wait for one of the host's six
	// connections [DL-R48].
	WaitHostLimit = "server:limit"
	// WaitServer is a job held by a host's Retry-After [DL-R49, DL-R53].
	// Argument: the Unix time in seconds the hold ends.
	WaitServer = "server:wait"
	// WaitRetry is a job waiting out its retry backoff, or a failing
	// host's cooldown [DL-R49]. Argument: the Unix time in seconds of the
	// next try.
	WaitRetry = "backoff:retry"
)

// waitUntil is a word naming a time.
func waitUntil(word string, at time.Time) string {
	return word + ":" + strconv.FormatInt(at.Unix(), 10)
}

// LiveProgress is one download's live progress.
type LiveProgress struct {
	// Done and Total are the bytes this runner counts as arrived and the
	// artifact's size, 0 when unknown.
	Done, Total int64
	// Rate is the bytes per second over the last RateWindow of transfer,
	// 0 until RateWarmup of transfer exists.
	Rate int64
	// ETA is the time the rest takes at Rate, 0 when there is none: the
	// total is unknown or the rate is not yet measured.
	ETA time.Duration
	// Moving reports that the job is transferring now.
	Moving bool
}

// LiveDownloads is the live state of a runner's downloads. The zero value is ready
// to use and safe for concurrent use. A runtime gives one to its runner and
// to its observation, so both read the same state.
type LiveDownloads struct {
	mu sync.Mutex
	// words are the scheduler's, replaced at each look; at are the words
	// the transport set for a running job's requests.
	words  map[string]string
	at     map[string]string
	meters map[string]*rateMeter
	now    func() time.Time
}

func (s *LiveDownloads) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// Waiting is the word naming what holds job id now, or "".
func (s *LiveDownloads) Waiting(id string) string {
	if s == nil {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if word := s.words[id]; word != "" {
		return word
	}
	// A request waiting at a host holds a job only while none of its
	// requests moves a byte: a segment waiting for a connection beside
	// segments that transfer is no wait.
	if word := s.at[id]; word != "" {
		if m := s.meters[id]; m == nil || !m.movedWithin(s.clock(), time.Second) {
			return word
		}
	}
	return ""
}

// Progress is job id's live progress, and false when this runner holds no
// measurement of it.
func (s *LiveDownloads) Progress(id string) (LiveProgress, bool) {
	if s == nil {
		return LiveProgress{}, false
	}
	s.mu.Lock()
	m := s.meters[id]
	s.mu.Unlock()
	if m == nil {
		return LiveProgress{}, false
	}
	return m.read(s.clock()), true
}

// setWords replaces the scheduler's words.
func (s *LiveDownloads) setWords(words map[string]string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.words = words
}

// hold records the word a running job's request waits on, "" when it moves.
func (s *LiveDownloads) hold(id, word string) {
	if s == nil || id == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if word == "" {
		delete(s.at, id)
		return
	}
	if s.at == nil {
		s.at = map[string]string{}
	}
	s.at[id] = word
}

// begin starts a run of job id from done of total bytes and returns its
// meter. A job's meter outlives a pause, so a resumed transfer carries its
// rate on instead of starting the measurement over.
func (s *LiveDownloads) begin(id string, done, total int64) *rateMeter {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.meters == nil {
		s.meters = map[string]*rateMeter{}
	}
	m := s.meters[id]
	if m == nil {
		m = &rateMeter{clock: s.clock}
		s.meters[id] = m
	}
	m.start(s.clock(), done, total)
	return m
}

// end forgets job id once it is over.
func (s *LiveDownloads) end(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.meters, id)
	delete(s.at, id)
	delete(s.words, id)
}

// keepOnly forgets the meters of jobs other than live, which a look found
// unfinished.
func (s *LiveDownloads) keepOnly(live map[string]bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range s.meters {
		if !live[id] {
			delete(s.meters, id)
		}
	}
	for id := range s.at {
		if !live[id] {
			delete(s.at, id)
		}
	}
}

// rateMeter measures one job's rate over its transfer time. Its clock runs only
// while the job transfers, so a pause neither lowers the rate nor starts the
// measurement again [DL-R59].
type rateMeter struct {
	mu sync.Mutex
	// ran is the transfer time before the current run, and since the
	// current run's start; running is whether one is under way.
	ran     time.Duration
	since   time.Time
	running bool
	// slots hold the bytes of each rateBucket of transfer time; head is the
	// index, in buckets since the first run, of the newest.
	slots [rateSlots]int64
	head  int64
	// done and total are the bytes arrived and the artifact's size.
	done, total int64
	// last is when a byte last arrived.
	last time.Time
	// pending counts bytes added since the last fold; clock is the time.
	pending int64
	clock   func() time.Time
}

func (m *rateMeter) start(now time.Time, done, total int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fold(now)
	if m.running {
		m.ran += now.Sub(m.since)
	}
	m.since, m.running = now, true
	m.done = done
	if total > 0 {
		m.total = total
	}
}

// stop ends the current run.
func (m *rateMeter) stop(now time.Time) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fold(now)
	if m.running {
		m.ran += now.Sub(m.since)
		m.running = false
	}
}

// setTotal records a size the transfer learned.
func (m *rateMeter) setTotal(total int64) {
	if m == nil || total <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.total == 0 {
		m.total = total
	}
}

// restart records that the transfer threw its bytes away and begins at done.
func (m *rateMeter) restart(done int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fold(m.clock())
	m.done = done
}

// add counts n bytes that arrived now, in the bucket of this moment's
// transfer time.
func (m *rateMeter) add(n int64) {
	if m == nil || n <= 0 {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pending += n
	m.fold(m.clock())
}

// elapsed is the transfer time at now.
func (m *rateMeter) elapsed(now time.Time) time.Duration {
	if m.running {
		return m.ran + max(0, now.Sub(m.since))
	}
	return m.ran
}

// fold moves the pending bytes into the bucket of now's transfer time,
// clearing the buckets the clock passed without bytes.
func (m *rateMeter) fold(now time.Time) {
	at := int64(m.elapsed(now) / rateBucket)
	if at > m.head {
		for i := m.head + 1; i <= at && i <= m.head+int64(rateSlots); i++ {
			m.slots[i%int64(rateSlots)] = 0
		}
		m.head = at
	}
	if n := m.pending; n > 0 {
		m.pending = 0
		m.slots[m.head%int64(rateSlots)] += n
		m.done += n
		if m.total > 0 && m.done > m.total {
			m.done = m.total
		}
		m.last = now
	}
}

// movedWithin reports that bytes arrived within d of now.
func (m *rateMeter) movedWithin(now time.Time, d time.Duration) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fold(now)
	return m.running && !m.last.IsZero() && now.Sub(m.last) < d
}

func (m *rateMeter) read(now time.Time) LiveProgress {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fold(now)
	p := LiveProgress{Done: m.done, Total: m.total, Moving: m.running}
	elapsed := m.elapsed(now)
	if elapsed < RateWarmup {
		return p
	}
	// The window covers the last rateSlots buckets, the newest one partly.
	oldest := max(0, m.head-int64(rateSlots)+1)
	window := elapsed - time.Duration(oldest)*rateBucket
	if window <= 0 {
		return p
	}
	var sum int64
	for i := oldest; i <= m.head; i++ {
		sum += m.slots[i%int64(rateSlots)]
	}
	p.Rate = int64(float64(sum) / window.Seconds())
	if p.Rate > 0 && p.Total > 0 && p.Done < p.Total {
		p.ETA = time.Duration(float64(p.Total-p.Done) / float64(p.Rate) * float64(time.Second))
	}
	return p
}

// status is the runner's live status: its Live, or one of its own.
func (r *Runner) status() *LiveDownloads {
	if r.Live != nil {
		return r.Live
	}
	if s := r.ownStatus.Load(); s != nil {
		return s
	}
	r.ownStatus.CompareAndSwap(nil, &LiveDownloads{})
	return r.ownStatus.Load()
}

// meterOf is job id's meter while it runs, or nil.
func (r *Runner) meterOf(id string) *rateMeter {
	s := r.status()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.meters[id]
}

// hostWaitKey carries the function a job's requests call with the word of
// the host wait they meet, and "" once they hold a connection [DL-R60].
type hostWaitKey struct{}

func withHostWait(ctx context.Context, note func(word string)) context.Context {
	return context.WithValue(ctx, hostWaitKey{}, note)
}

// noteHostWait tells ctx's job what its request waits on at the host.
func noteHostWait(ctx context.Context, word string) {
	if note, ok := ctx.Value(hostWaitKey{}).(func(string)); ok {
		note(word)
	}
}
