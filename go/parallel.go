package download

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// BoundariesAttr is where a source publishes the ranges it is actually stored
// in: the end offset of each range, ascending, comma separated.
//
// HuggingFace's Xet reconstruction endpoint answers, before a payload byte
// moves, with a byte-exact partition of a 2.2 GB artifact into 310 ranges from
// 1.3 MB to 67 MB. Cutting an artifact like that on a grid of our own would put
// every single request across a storage boundary. Where a source says how it is
// stored, that is better than anything we can guess — and because boundaries
// are a property of the source, they belong on the source entry and no contract
// had to change to carry them.
//
// Nothing in this repository writes it yet — a resolver that reads a
// reconstruction manifest would. Absent it, gridPlan chooses.
const BoundariesAttr = "boundaries"

const (
	// minRangeSize is the floor on a range this layer chooses for itself, and the
	// grid steps by doubling from it so a larger artifact's ranges nest inside a
	// smaller one's rather than crossing them. Two owners that picked different
	// sizes then still agree about where a boundary is.
	minRangeSize = 16 << 20
	// maxRanges bounds the request count on a very large artifact.
	maxRanges = 512
	// minParallel is where several connections start being worth more than the
	// second pass over the file they cost. Below two ranges there is nothing to
	// run in parallel anyway.
	minParallel = 2 * minRangeSize
)

// DefaultConnections is how many ranges of one artifact an owner fetches at once.
//
// Eight, and the number is a guess: Ollama uses sixteen, aria2 defaults to five,
// and the one thing measured here is eight against one. Nobody has measured
// where it stops helping, or where a host starts refusing, so it is a field on Runner
// rather than a constant a caller cannot argue with.
const DefaultConnections = 8

// plan is where an artifact may be cut. Cuts are interior offsets, ascending.
type plan struct {
	size int64
	cuts []int64
}

// rangeFloor is the smallest range this layer will choose for an artifact of this
// size: minRangeSize, doubled until the whole artifact fits in maxRanges of them.
func rangeFloor(size int64) int64 {
	floor := int64(minRangeSize)
	for size/floor > maxRanges {
		floor <<= 1
	}
	return floor
}

func gridPlan(size int64) plan {
	step := rangeFloor(size)
	p := plan{size: size}
	for at := step; at < size; at += step {
		p.cuts = append(p.cuts, at)
	}
	return p
}

// publishedPlan reads the boundaries a source declared, refusing the whole
// attribute if any part of it is not ascending and inside the artifact, or if
// there are more of them than this layer would ever cut for itself. A
// half-understood partition is worse than none: it would put requests across
// boundaries while claiming to respect them.
//
// The count is a bound on a foreign plan, and it is checked while parsing so a
// hostile attribute is refused before it is allocated. Every cut is a request,
// an fsync and a record rewrite, so a source declaring a million of them for a
// 64 MiB artifact is a denial of service with our own scheduler as the weapon —
// and a resolver that copies Xet reconstruction boundaries into Attrs is
// copying network data into this field. A plan from a source is input, and gets
// the same suspicion as a digest from one.
func publishedPlan(src Source, size int64) (plan, bool) {
	raw := strings.TrimSpace(src.Attrs[BoundariesAttr])
	if raw == "" {
		return plan{}, false
	}
	p := plan{size: size}
	prev := int64(0)
	for raw != "" {
		field, rest, _ := strings.Cut(raw, ",")
		raw = rest
		n, err := strconv.ParseInt(strings.TrimSpace(field), 10, 64)
		if err != nil || n <= prev || n >= size || len(p.cuts) >= maxRanges-1 {
			return plan{}, false
		}
		p.cuts = append(p.cuts, n)
		prev = n
	}
	return p, len(p.cuts) > 0
}

// coarsened is the plan with every range shorter than the floor merged into its
// neighbour, on boundaries the plan already declared.
//
// A published partition can be finer than anything worth fetching separately —
// 512 ranges of 128 KiB is 512 requests, 512 fsyncs and 512 record rewrites for
// an artifact one request would carry. Merging keeps every cut it keeps, so no
// request crosses a boundary the source named; it only declines to stop at all
// of them.
func (p plan) coarsened() plan {
	floor := rangeFloor(p.size)
	out := plan{size: p.size}
	prev := int64(0)
	for _, c := range p.cuts {
		if c-prev < floor || p.size-c < floor {
			continue
		}
		out.cuts = append(out.cuts, c)
		prev = c
	}
	return out
}

// rangesOf cuts one gap at the plan's boundaries, so no request straddles one.
func (p plan) rangesOf(g job.Range) job.Ranges {
	var out job.Ranges
	at := g.Start
	for _, c := range p.cuts {
		if c <= at {
			continue
		}
		if c >= g.End {
			break
		}
		out = append(out, job.Range{Start: at, End: c})
		at = c
	}
	if at < g.End {
		out = append(out, job.Range{Start: at, End: g.End})
	}
	return out
}

// gaps is what is left to fetch: the artifact minus what is already proven.
//
// This is the whole of resuming from a range set rather than a prefix. A
// predecessor that proved [0,16M) and [32M,48M) leaves two gaps, and a
// successor fetches both — where a prefix-only reader would re-fetch the
// second range because it has no way to say it already has it.
func gaps(size int64, have job.Ranges) job.Ranges {
	// A set this layer cannot make sense of is read as nothing proven, which
	// re-fetches rather than leaving a hole in a file somebody will call
	// delivered.
	proven, err := job.CanonicalRanges(have)
	if err != nil {
		proven = nil
	}
	return proven.Missing(0, size)
}

func covered(rs job.Ranges) int64 {
	var n int64
	for _, r := range rs {
		n += r.End - r.Start
	}
	return n
}

func (r *Runner) connections() int {
	if r.Connections > 0 {
		return r.Connections
	}
	return 1
}

// rangeSource is a source that has been asked, and answered, that it serves
// bounded ranges of this artifact.
type rangeSource struct {
	src Source
	rf  RangeFetcher
}

// rangePlan decides whether this job is fetched as several ranges at once, and
// answers no in every case where one stream is the better answer: no artifact
// length to partition, an artifact small enough that the second hashing pass
// costs more than the concurrency saves, a tier that owns its own scheduling,
// or a source that will not serve a bounded request.
//
// Every source that will serve ranges is returned, in priority order, not only
// the first: one range refused by one source used to end the whole run, and the
// next sweep re-planned onto the same source, forever. The probe that qualifies
// each one is a single byte, and it is what makes the fallback safe — a source
// answering ranges of a DIFFERENT artifact would answer each request with a
// Content-Range naming exactly what was asked for.
//
// The plan comes from the first source that qualifies, because boundaries are a
// property of a source and mixing two sources' partitions would put requests
// across both.
func (r *Runner) rangePlan(ctx context.Context, rec *job.Record, spec Spec) ([]rangeSource, plan, bool) {
	if r.connections() < 2 || spec.Artifact.Size < minParallel {
		return nil, plan{}, false
	}
	var serving []rangeSource
	var p plan
	credentials := r.credentialsForOperation(rec.ID)
	for _, src := range byPriority(spec.Sources) {
		if networkAllows(ctx) != nil {
			return nil, plan{}, false
		}
		f, ok := r.Fetchers.For(src, r.fetcherRequires(rec.Requires))
		if !ok {
			continue
		}
		rf, ok := f.(RangeFetcher)
		if !ok {
			continue
		}
		if r.Reach.check(src.Locator) != nil {
			continue
		}
		headers, err := headersFor(src, credentials)
		if err != nil {
			continue
		}
		size, ranged, err := rf.Ranged(withCredentialHops(ctx, src, credentials, headers), src, headers)
		if err != nil || !ranged {
			continue
		}
		// A source whose length disagrees with the spec cannot serve what was
		// asked for. Falling back to one stream makes that surface as the
		// length error it is, rather than as ranges that never meet.
		if size != spec.Artifact.Size {
			continue
		}
		if len(serving) == 0 {
			q, ok := publishedPlan(src, size)
			if !ok {
				q = gridPlan(size)
			}
			if p = q.coarsened(); len(p.cuts) == 0 {
				continue
			}
		}
		serving = append(serving, rangeSource{src: src, rf: rf})
	}
	return serving, p, len(serving) > 0
}

func byPriority(sources []Source) []Source {
	out := append([]Source(nil), sources...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].Priority < out[j].Priority })
	return out
}

// resumable is what a predecessor proved and is still on disk.
//
// A range is written at its own offset, so the file's length bounds only the
// highest proven end — the middle of it may be a hole nobody has filled. That
// is why the single-stream rule ("the smaller of the checkpoint and the file")
// cannot be reused here, and why a range past the end of the file is dropped
// rather than the whole checkpoint being distrusted.
func resumable(rec *job.Record, partial string) (job.Ranges, error) {
	cp, err := CheckpointOf(rec)
	if err != nil {
		return nil, err
	}
	// Ranges proven under a weak Last-Modified may belong to a version the
	// source replaced within the same second; a range fetched now would splice
	// the two [DL-V4]. They prove nothing, the same rule planResume applies.
	if restartsWeak(cp) {
		return nil, nil
	}
	rs := cp.Verified
	onDisk := int64(0)
	if st, err := os.Stat(partial); err == nil {
		onDisk = st.Size()
	}
	var out job.Ranges
	for _, x := range rs {
		x.End = min(x.End, onDisk)
		if x.End > x.Start {
			out = append(out, x)
		}
	}
	return job.CanonicalRanges(out)
}

// parallel fetches every gap in the artifact with several connections at once,
// under the one lease this owner already holds.
//
// A parallel fetcher is one owner with several connections, not several owners.
// Nothing here claims, renews or releases on its own account: the ranges share
// this process's claim and its keeper, and a second owner is refused by the
// store exactly as it is today.
//
// The digest is order-dependent, so a gapped plan cannot hash as it writes.
// This returns the total proven and no digest; the caller hashes the finished
// file in a second pass. There is no way round it and it is not papered over —
// on a fresh download that is one extra read of the file at disk speed, and on
// a resume it is the same read the single-stream path already does to rebuild
// its rolling hash over the prefix it is keeping.
func (r *Runner) parallel(ctx context.Context, rec *job.Record, epoch int64, partial string, serving []rangeSource, p plan, have job.Ranges, carried Validators, onIntent func(job.Want)) (int64, error) {
	f, err := os.OpenFile(partial, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	// A tail past the end of the artifact is not part of the artifact: a
	// predecessor's overflow, a stray copy, whatever else was at this path. The
	// file is opened without truncation because ranges land in the middle of it,
	// so nothing else would ever remove those bytes — they survive every range,
	// the second pass hashes them with the rest, and a digest mismatch discards
	// every proven range for bytes nothing asked for.
	if st, serr := f.Stat(); serr == nil && st.Size() > p.size {
		if err := f.Truncate(p.size); err != nil {
			return 0, err
		}
	}

	// The cancel is taken BEFORE the keeper starts, so the intent callback can
	// be set once, at construction, and read without a lock. It used to be
	// installed afterwards under the progress mutex, which made observing intent
	// contend with recording a range: a keeper parked behind one slow checkpoint
	// renewed nothing, the lease lapsed under an owner that was alive and about
	// to honour the pause, and the record was left running under a dead lease.
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	w := &progress{
		store: r.Store, id: rec.ID, epoch: epoch,
		file: f, size: p.size,
		have:       append(job.Ranges(nil), have...),
		landed:     map[int64]int64{},
		interval:   r.PersistInterval,
		landTrace:  r.landTrace,
		syncLanded: r.syncLanded,
		landClock:  r.landClock,
		total:      &r.moved,
		meter:      r.meterOf(rec.ID),
		validators: carried.Version(),
		owner:      carried.Source,
		onIntent:   func(want job.Want) { onIntent(want); stop() },
	}
	w.snapAt = w.now()
	// The keeper holds the lease here, and reads intent too. Renewal cannot ride
	// the data callback across eight goroutines, and a range can be minutes on a
	// thin link — so an owner that only looked at the record when a range landed
	// would have a pause button that takes minutes to work. The renewals read the
	// record three times a TTL anyway; both questions are answered there.
	ctx, keep := r.keepWatching(ctx, rec.ID, epoch, func(latest *job.Record) {
		w.observe(latest.Wants())
	})
	defer keep.stop()
	w.keep = keep
	// A range is minutes on a thin link, and a qualification run restarted a
	// 16 MiB range from its first byte after receiving 4 MiB of it. What each
	// range has landed is checkpointed on the persistence interval, and once
	// more when the transfer stops.
	quiet := r.landedOnTimer(w)

	var todo job.Ranges
	for _, g := range gaps(p.size, have) {
		todo = append(todo, p.rangesOf(g)...)
	}

	// Below segmentFloor the runner's Connections fetch the plan's ranges in
	// order. At and above it the count adapts and free connections split the
	// widest range still arriving [DL-R55].
	adaptive := p.size >= r.segmentFloor()
	segs := &segmenter{todo: todo, split: adaptive && cuttable(serving)}
	fail := make(chan error, segmentsMax+r.connections())
	// live counts the connections running. When the last one ends, nothing
	// is left to fetch or the context ended, and no connection starts after.
	var (
		spawnMu  sync.Mutex
		live     int
		finished bool
		allEnded = make(chan struct{})
	)
	var worker func()
	spawn := func(n int) {
		spawnMu.Lock()
		defer spawnMu.Unlock()
		if finished {
			return
		}
		live += n
		for range n {
			go worker()
		}
	}
	worker = func() {
		defer func() {
			spawnMu.Lock()
			defer spawnMu.Unlock()
			if live--; live == 0 {
				finished = true
				close(allEnded)
			}
		}()
		for ctx.Err() == nil {
			rng, cut, ok := segs.next()
			if !ok {
				return
			}
			err := r.fetchRange(ctx, rec.ID, serving, w, RangeRequest{
				Range: rng, Out: f, Beat: keep.beat,
				Landed: w.arrival(rng.Start), Cut: cut,
			})
			if err == nil {
				err = w.proved(job.Range{Start: rng.Start, End: cut.End()})
			}
			segs.done(cut)
			if err != nil {
				select {
				case fail <- err:
				default:
				}
				stop()
				return
			}
		}
	}
	controlled := make(chan struct{})
	controlling := make(chan struct{})
	if adaptive {
		limit := segmentLimit(serving)
		start := min(segmentsStart, limit)
		spawn(segs.setTarget(start))
		go func() {
			defer close(controlling)
			segmentControl(controlled, r.segmentWindow(), &w.moved, segs, start, limit, spawn)
		}()
	} else {
		close(controlling)
		spawn(segs.setTarget(r.connections()))
	}
	<-allEnded
	close(controlled)
	<-controlling
	quiet()
	// Every range has ended and the ticker has stopped, so no checkpoint starts
	// after one still running ends.
	w.awaitKeeping()

	// Read the context BEFORE stopping the keeper: stopping cancels the context
	// this work ran under, and asking afterwards would report every finished
	// transfer as cancelled.
	cancelled := ctx.Err()
	fence := keep.stop()
	var failed error
	select {
	case failed = <-fail:
	default:
	}
	// The ranges a stop cut off keep what they landed, unless the store has
	// already refused this epoch.
	if !fencing(fence) {
		if err := w.keepLanded(); err != nil && failed == nil && fence == nil && cancelled == nil {
			failed = err
		}
	}
	done := covered(w.snapshot())
	switch {
	case fence != nil:
		return done, fence
	case failed != nil:
		return done, failed
	case cancelled != nil:
		return done, cancelled
	}
	return done, f.Sync()
}

// fetchRange gets one range, from the first source that will serve it.
//
// A range refused by one source used to end the run, which left the job to be
// re-planned onto the same source by the next sweep and refused again. The
// preference between failures is the one the single-stream path makes: a source
// that says no does not speak for a mirror that merely dropped the connection.
func (r *Runner) fetchRange(ctx context.Context, operationID string, serving []rangeSource, w *progress, req RangeRequest) error {
	var last error
	credentials := r.credentialsForOperation(operationID)
	// A source that fails part way has still landed its bytes, and the next
	// source is asked only for the rest of the range.
	var reached atomic.Int64
	reached.Store(req.Range.Start)
	report := req.Landed
	req.Landed = func(at int64) {
		if at > reached.Load() {
			reached.Store(at)
		}
		if report != nil {
			report(at)
		}
	}
	for _, s := range serving {
		if err := networkAllows(ctx); err != nil {
			return err
		}
		if req.Cut != nil {
			// Another connection may have taken the rest of this range.
			req.Range.End = req.Cut.End()
		}
		if at := reached.Load(); at > req.Range.Start && at < req.Range.End {
			req.Range.Start = at
		}
		if req.Range.Start >= req.Range.End {
			return nil
		}
		req.Source = s.src
		if w != nil {
			// Validators belong to the source that named them: a mirror of the
			// same bytes carries its own ETag and Last-Modified [DL-V2].
			key := sourceKey(s.src)
			req.Validators = w.versionFor(key)
			req.Observed = func(v Validators) error { return w.served(key, v) }
		}
		// Credentials are resolved per range, not once for the run. A read token
		// from a content-addressed store is good for minutes and a 40 GB
		// artifact is 132 of these over hours; headers taken once would start
		// returning 401 two thirds of the way through, at the point where the
		// cost of being wrong is highest.
		headers, err := headersFor(s.src, credentials)
		if err == nil {
			// Recorded as a source that may deliver bytes before it is
			// opened [DL-R54].
			err = r.marksFor(operationID).mark(s.src)
		}
		if err == nil {
			req.Headers = headers
			req.Reach = r.Reach
			err = s.rf.FetchRange(withCredentialHops(ctx, s.src, credentials, headers), req)
		}
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		// A source that names another version has said the artifact changed.
		// The next source's range would land beside proven ranges of the old
		// version, and a job without a digest would deliver the splice, so the
		// run ends here and transfer restarts it from byte zero [DL-V2].
		if errors.Is(err, ErrVersionChanged) {
			return err
		}
		if last == nil || Permanent(last) || !Permanent(err) {
			last = err
		}
	}
	return last
}

// progress is the proven set, and the only thing that writes it down.
type progress struct {
	store job.Store
	id    string
	epoch int64
	file  *os.File
	keep  *keeper
	size  int64

	// onIntent is set once, before any goroutine exists, and read without a
	// lock: the keeper calls it, and a keeper that has to wait for a checkpoint
	// stops renewing the lease it is there to hold.
	onIntent func(job.Want)

	// validators name the version every proven range came from. They start as
	// the predecessor's and, when it recorded none, are what the first range
	// response names [DL-V1]. vmu is never held across a record write.
	vmu        sync.Mutex
	validators Validators
	// owner is the source that named validators; the checkpoint keeps it as
	// Validators.Source. Empty means they were carried from a checkpoint that
	// does not name the source, and they go to every source.
	owner string
	// mirrors holds the first validators each other source named in this run,
	// by source key. They are never checkpointed: a resume starts them afresh,
	// and the digest guards a mirror's bytes across runs [DL-V2].
	mirrors map[string]Validators

	mu   sync.Mutex
	have job.Ranges

	// landed is how far each range still arriving has written, by the range's
	// start. It has its own lock because writers report into it on the data
	// path, and mu is held across a record write.
	lmu    sync.Mutex
	landed map[int64]int64
	// interval is the persistence interval. Half an interval after the last
	// checkpoint's snapshot, the chunk that lands or the ticker starts the next
	// checkpoint in the background, and nobody waits for it. A chunk waits only
	// when a full interval has passed since that snapshot and the checkpoint
	// has not ended. A disk that syncs within half an interval never holds a
	// connection, and a crash loses at most one interval of transfer and one
	// chunk a connection. On a slower disk a crash loses at most two intervals
	// and one chunk a connection.
	interval time.Duration
	// landTrace, when a test sets it on the Runner, hears each chunk a range
	// writes and each checkpoint of the landed parts: its snapshot and its end,
	// in order. syncLanded, when set, flushes the partial in place of
	// (*os.File).Sync; a test holds it to stand for a slow disk.
	landTrace  func(landEvent)
	syncLanded func(*os.File) error
	// landClock, when a test sets it on the Runner, is the clock the
	// checkpoint schedule reads in place of time.Now.
	landClock func() time.Time
	// snapAt is when the last checkpoint read landed. keeping is set while that
	// checkpoint runs, and kept closes when it ends, so one runs at a time. All
	// three are guarded by lmu.
	snapAt  time.Time
	keeping bool
	kept    chan struct{}
	// moved counts the bytes landed in this run, for the segment count's
	// throughput windows [DL-R55].
	moved atomic.Int64
	// total is the runner's count of bytes written, for its pool [DL-R58].
	total *atomic.Int64
	// meter is the job's live rate [DL-R59].
	meter *rateMeter
}

// version is the validators the checkpoint records: the version and the
// source that named it.
func (p *progress) version() Validators {
	p.vmu.Lock()
	defer p.vmu.Unlock()
	v := p.validators
	v.Source = p.owner
	return v
}

// sourceKey names a source for scoping validators, and is what the checkpoint
// records as validators.source: the locator exactly as the job's source list
// spells it, scheme included, such as "https://host/path" [DL-V2].
func sourceKey(s Source) string { return s.Locator }

// versionFor is the If-Range a range asks the source key for: the recorded
// validators when that source named them or they were carried, and for another
// source the validators it named earlier in this run, if any.
func (p *progress) versionFor(key string) Validators {
	p.vmu.Lock()
	defer p.vmu.Unlock()
	if p.owner != "" && p.owner != key {
		return p.mirrors[key]
	}
	return p.validators
}

// served is the Observed callback for the source key: it records the version
// the first response names when none is known, and refuses a range the same
// source serves from any other version. Another source is held to the first
// validators it named in this run, since a mirror's validators name the
// mirror; across runs the digest guards its bytes. A response naming only a
// weak Last-Modified records Weak, and the next resume restarts from byte zero
// [DL-V4]. One naming nothing proves nothing either way.
func (p *progress) served(key string, v Validators) error {
	if v.Empty() && !v.Weak {
		return nil
	}
	p.vmu.Lock()
	defer p.vmu.Unlock()
	if p.validators.Empty() && !p.validators.Weak {
		p.validators = v
		p.owner = key
		return nil
	}
	want := p.validators
	mirror := false
	if p.owner != "" && p.owner != key {
		known, ok := p.mirrors[key]
		if !ok {
			if p.mirrors == nil {
				p.mirrors = map[string]Validators{}
			}
			p.mirrors[key] = v
			return nil
		}
		want = known
		mirror = true
	}
	// The source has strengthened the same timestamp, rather than named a
	// different version. A legacy weak record without a timestamp cannot prove
	// this comparison and keeps the existing refusal/restart behavior.
	if want.Weak && want.ETag == "" && want.LastModified != "" &&
		!v.Weak && v.ETag == "" && v.LastModified == want.LastModified {
		if mirror {
			p.mirrors[key] = v
		} else {
			p.validators = v
		}
		return nil
	}
	if v != want {
		return fmt.Errorf("%w: %s was held to %+v and served this range of %+v", ErrVersionChanged, key, want, v)
	}
	return nil
}

// arrival is the Landed callback for the range starting at start.
func (p *progress) arrival(start int64) func(int64) {
	return func(at int64) {
		p.lmu.Lock()
		if prev := max(p.landed[start], start); at > prev {
			p.moved.Add(at - prev)
			if p.total != nil {
				p.total.Add(at - prev)
			}
			p.meter.add(at - prev)
			p.landed[start] = at
		}
		now := p.now()
		if p.landTrace != nil {
			p.landTrace(landEvent{kind: landWritten, start: start, at: now})
		}
		for p.interval > 0 {
			age := now.Sub(p.snapAt)
			if !p.keeping {
				if age >= p.interval/2 {
					p.startKeeping()
				}
				break
			}
			if age < p.interval {
				break
			}
			// The running checkpoint read what landed a full interval ago or
			// more: this connection writes again once it has ended.
			kept := p.kept
			if p.landTrace != nil {
				p.landTrace(landEvent{kind: landWaited, start: start, at: now})
			}
			p.lmu.Unlock()
			<-kept
			p.lmu.Lock()
			now = p.now()
		}
		p.lmu.Unlock()
	}
}

type landEventKind byte

const (
	landWritten  landEventKind = 'w' // a chunk of the range at start landed
	landSnapshot landEventKind = 's' // a checkpoint read what had landed
	landKept     landEventKind = 'e' // that checkpoint ended
	landProved   landEventKind = 'p' // the range at start landed whole
	landWaited   landEventKind = 'W' // the range at start waits for the checkpoint
)

type landEvent struct {
	kind  landEventKind
	start int64
	at    time.Time
	parts int // ranges still arriving that a snapshot names
}

// startKeeping takes a snapshot of what every range still arriving has landed
// and checkpoints it in the background. lmu is held and no checkpoint runs.
func (p *progress) startKeeping() {
	parts := p.snapshotLanded()
	go func() {
		// A refusal that fences this owner cancels the transfer inside record,
		// and any other failure leaves the next checkpoint to try again.
		//unchecked: see comment above
		_ = p.keepParts(parts)
		p.endKeeping()
	}()
}

// snapshotLanded reads the landed part of every range still arriving and marks
// a checkpoint as running. lmu is held.
func (p *progress) snapshotLanded() job.Ranges {
	parts := make(job.Ranges, 0, len(p.landed))
	for start, at := range p.landed {
		if at > start {
			parts = append(parts, job.Range{Start: start, End: at})
		}
	}
	p.snapAt = p.now()
	p.keeping = true
	p.kept = make(chan struct{})
	if p.landTrace != nil {
		p.landTrace(landEvent{kind: landSnapshot, at: p.snapAt, parts: len(parts)})
	}
	return parts
}

// endKeeping marks the running checkpoint ended and lets the chunks waiting
// for it go on.
func (p *progress) endKeeping() {
	p.lmu.Lock()
	defer p.lmu.Unlock()
	if p.landTrace != nil {
		p.landTrace(landEvent{kind: landKept, at: p.now()})
	}
	p.keeping = false
	close(p.kept)
}

// now is the time the checkpoint schedule reads.
func (p *progress) now() time.Time {
	if p.landClock != nil {
		return p.landClock()
	}
	return time.Now()
}

// awaitKeeping returns once no checkpoint runs.
func (p *progress) awaitKeeping() {
	p.lmu.Lock()
	for p.keeping {
		kept := p.kept
		p.lmu.Unlock()
		<-kept
		p.lmu.Lock()
	}
	p.lmu.Unlock()
}

// keepLanded checkpoints the landed part of every range still arriving, once
// any checkpoint already running has ended, and returns when it is written.
func (p *progress) keepLanded() error {
	p.lmu.Lock()
	for p.keeping {
		kept := p.kept
		p.lmu.Unlock()
		<-kept
		p.lmu.Lock()
	}
	parts := p.snapshotLanded()
	p.lmu.Unlock()
	defer p.endKeeping()
	return p.keepParts(parts)
}

// keepParts records parts as proven. The offsets were read before the sync, so
// every byte the checkpoint names was written before the file was flushed.
func (p *progress) keepParts(parts job.Ranges) error {
	if len(parts) == 0 {
		return nil
	}
	flush := (*os.File).Sync
	if p.syncLanded != nil {
		flush = p.syncLanded
	}
	if err := flush(p.file); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	next := p.have
	for _, part := range parts {
		var err error
		if next, err = next.Add(part.Start, part.End); err != nil {
			return err
		}
	}
	if covered(next) == covered(p.have) {
		return nil
	}
	p.have = next
	return p.record()
}

// landedOnTimer starts a checkpoint in the background every half
// PersistInterval, when none runs and the last one's snapshot is half an
// interval old, until the returned stop. It serves a connection gone quiet.
// A range that lands whole is proved at once, so the range is the byte bound.
func (r *Runner) landedOnTimer(p *progress) (stop func()) {
	if r.PersistInterval <= 0 {
		return func() {}
	}
	done, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		half := r.PersistInterval / 2
		if half <= 0 {
			half = r.PersistInterval
		}
		t := time.NewTicker(half)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				p.lmu.Lock()
				if !p.keeping && p.now().Sub(p.snapAt) >= r.PersistInterval/2 {
					p.startKeeping()
				}
				p.lmu.Unlock()
			}
		}
	}()
	return func() {
		close(done)
		<-finished
	}
}

// proved records one landed range. Durability comes before the claim: the file
// is synced first, so a record saying those bytes are proven is never ahead of
// the bytes themselves.
func (p *progress) proved(rng job.Range) error {
	// Outside the lock. Sync flushes the whole file rather than this range, so
	// holding the proven set across it only stops the other connections recording
	// what they landed.
	if err := p.file.Sync(); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	next, err := p.have.Add(rng.Start, rng.End)
	if err != nil {
		return err
	}
	p.have = next
	p.lmu.Lock()
	delete(p.landed, rng.Start)
	if p.landTrace != nil {
		p.landTrace(landEvent{kind: landProved, start: rng.Start, at: p.now()})
	}
	p.lmu.Unlock()
	return p.record()
}

// record writes the proven set down, with mu held.
func (p *progress) record() error {
	done := covered(p.have)
	updated, err := p.store.Update(p.id, p.epoch, func(rr *job.Record) error {
		rr.Progress.Done = done
		if rr.Progress.Total == 0 {
			rr.Progress.Total = p.size
		}
		rr.Progress.UpdatedAt = job.At(time.Now())
		// The validators go down with the proven bytes. A checkpoint saying how
		// far it got but not WHICH version it got that far through is what lets
		// a successor splice two artifacts into one file, and writing the ranges
		// without them erased what a stream predecessor had recorded.
		return setCheckpoint(rr, Checkpoint{Verified: p.have, Validators: p.version()})
	})
	if err != nil {
		p.keep.refused(err)
		return err
	}
	if want := updated.Wants(); want != job.WantRun {
		p.onIntent(want)
	}
	return nil
}

// observe acts on what somebody asked for, noticed anywhere.
//
// It takes no lock, and that is the whole of it: the keeper calls this on every
// renewal, and a keeper waiting on the mutex that records a range is a keeper
// that is not renewing the lease.
func (p *progress) observe(want job.Want) {
	if want != job.WantRun {
		p.onIntent(want)
	}
}

func (p *progress) snapshot() job.Ranges {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append(job.Ranges(nil), p.have...)
}

// restartsWeak reports that a checkpoint was taken under a weak Last-Modified
// and proves no bytes to either resume path [DL-V4].
func restartsWeak(cp Checkpoint) bool { return cp.Validators.Weak }

// carriedValidators is what a resumed transfer starts from: the version its
// proven ranges came from, sent as If-Range. A weak checkpoint restarts from
// byte zero and carries nothing; the restarted run, like a fresh one, records
// the validators its first range response names (progress.served), so carrying
// Weak onto its bytes would discard them again at the next interruption.
// planResume returns the same zero Validators for a weak restart.
func carriedValidators(cp Checkpoint) Validators {
	if restartsWeak(cp) {
		return Validators{}
	}
	return cp.Validators
}
