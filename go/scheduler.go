package download

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// DefaultWorkers is how many jobs Adopt starts with when Runner.Workers is
// zero; the pool then adapts up to PoolMax [DL-R58].
const DefaultWorkers = PoolMin

// adoptRescan is how often Adopt looks for new work while its workers are
// busy when its store announces no changes, so a job submitted during a long
// transfer starts in a free slot, and an interactive one pauses background
// work promptly [DL-R46]. An announcing store's change events, a class set or
// a raise, and the next known due time wake it instead.
var adoptRescan = 500 * time.Millisecond

// Adopt runs every download nobody is working on. This is the reclamation path:
// a service calls it on start and finds the transfers that were in flight when
// the machine went to sleep, the app was closed, or the power went out.
//
// Up to Workers jobs run at once, or the adaptive pool's size when Workers is
// zero [DL-R58], each through Run and its claim. While any
// runs, Adopt looks again for work whenever a job ends, the store changes, the
// runtime sets a class or raise, a held job falls due, or the adaptive pool's
// window ends while work waits.
// What starts in a free slot is decided by schedule: class first, apps in turn
// within a class, one transfer per digest, and background work paused while
// interactive work runs or waits [DL-R46, DL-R47, DL-R50]. Each job is tried
// at most once per call, except a job paused for interactive work. Adopt
// returns when nothing it started is running and a look finds nothing new.
func (r *Runner) Adopt(ctx context.Context) (int, error) {
	orphans, unread, err := readable(r.Store.Orphans())
	if err != nil {
		return 0, err
	}
	var (
		mu     sync.Mutex
		n      int
		failed = []error{unread}
		wg     sync.WaitGroup
		active = map[string]*activeJob{}
		turns  = map[string]int{}
		turn   int
		tried  = map[string]bool{}
		// left holds the jobs that ended since the last orphan read began,
		// true for one paused for interactive work. That read may have met
		// their leases still held, so a look counts them as unfinished until
		// the next read [DL-R59].
		left = map[string]bool{}
	)
	ended := make(chan struct{}, 1)
	changes := job.WatchChanges(r.Store)
	defer changes.Close()
	storeChanged := changes.Changes()
	// A store that announces no changes is looked at on the cadence.
	var rescan <-chan time.Time
	stopRescan := func() {}
	defer func() { stopRescan() }()
	lookOnCadence := func() {
		if rescan == nil {
			ticker := time.NewTicker(adoptRescan)
			rescan, stopRescan = ticker.C, ticker.Stop
		}
	}
	if _, announced := r.Store.(interface{ WatchChanges() *job.StoreChanges }); !announced {
		lookOnCadence()
	}
	// start runs c in its own goroutine. The caller holds mu.
	start := func(c candidate) {
		jctx, cancel := context.WithCancel(ctx)
		tried[c.id] = true
		active[c.id] = &activeJob{view: c, cancel: cancel}
		turn++
		turns[c.app] = turn
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer cancel()
			adopted, err := r.adoptOne(jctx, c.id)
			mu.Lock()
			a := active[c.id]
			left[c.id] = a != nil && a.paused
			if a != nil && a.paused {
				// Paused for interactive work: the checkpoint is kept and
				// the lease let go, and the job may start again in this
				// call once nothing interactive runs or waits.
				delete(tried, c.id)
				if ctx.Err() == nil {
					err = nil
				}
			}
			delete(active, c.id)
			if adopted {
				n++
			}
			if err != nil {
				failed = append(failed, err)
			}
			mu.Unlock()
			select {
			case ended <- struct{}{}:
			default:
			}
		}()
	}
	relooked := false
	for ctx.Err() == nil {
		// Armed before this look reads them, so a change during it wakes
		// the next wait.
		classesChanged, raised := r.Classes.changed(), r.Raises.changed()
		cands := r.candidates(orphans, func(id string) bool {
			mu.Lock()
			defer mu.Unlock()
			_, running := active[id]
			return tried[id] || running
		})
		// Whether each candidate may join a running transfer or another
		// candidate's asks the applier's Check, so it is answered here,
		// outside the lock; schedule reads only these answers [DL-R54].
		mu.Lock()
		running := make([]candidate, 0, len(active))
		for _, a := range active {
			running = append(running, r.joinView(a.view))
		}
		mu.Unlock()
		answerJoins(cands, running)
		mu.Lock()
		views := make([]activeJob, 0, len(active))
		for _, a := range active {
			// A class the runtime sets for a running job, such as the
			// Panel's "Download now", counts from the next look.
			if r.Raises.Has(a.view.id) {
				a.view.class = ClassInteractive
			} else if class, ok := r.Classes.get(a.view.id); ok {
				a.view.class = class
			}
			view := *a
			view.view = r.joinView(view.view)
			views = append(views, view)
		}
		// An app's interactive jobs beyond four read as normal [DL-R52].
		r.capInteractive(cands, views)
		// The pool's size follows the total throughput while every slot
		// is busy and work waits [DL-R58].
		busy := 0
		for _, a := range views {
			if !a.paused {
				busy++
			}
		}
		workers := r.poolSize(time.Now(), len(cands) > 0 && busy >= r.currentPool())
		starts, pauses, held := schedule(cands, views, workers, turns)
		for _, id := range pauses {
			if a := active[id]; a != nil && !a.paused {
				a.paused = true
				a.cancel()
			}
		}
		for _, c := range starts {
			start(c)
		}
		// Every job left waiting names what holds it [DL-R60].
		r.noteWaits(orphans, active, left, held, r.Workers == 0 && workers <= PoolMin && r.nearFloor())
		idle := len(active) == 0
		skipped := maps.Clone(tried)
		for id := range active {
			skipped[id] = true
		}
		waiting := len(cands) > len(starts) && busy+len(starts) >= workers
		mu.Unlock()
		// Nothing is running: one more look at once catches work that arrived
		// while the last job ran, and an empty look, or a second idle one in
		// a row, ends the call. The execution sweep looks again on the next
		// store change.
		if idle && (relooked || !r.anyAdoptable(tried)) {
			break
		}
		relooked = idle
		// An idle call looks again at once; a busy one waits for the next
		// event or known due time.
		if !idle {
			var due <-chan time.Time
			var timer *time.Timer
			if wake := r.nextAdoptLook(orphans, skipped, waiting); !wake.IsZero() {
				timer = time.NewTimer(time.Until(wake))
				due = timer.C
			}
			select {
			case <-ended:
			case _, open := <-storeChanged:
				if !open {
					// The store's events ended: look on the cadence instead.
					storeChanged = nil
					lookOnCadence()
				}
			case <-classesChanged:
			case <-raised:
			case <-due:
			case <-rescan:
			case <-ctx.Done():
			}
			if timer != nil {
				timer.Stop()
			}
		}
		// A job that ended before this read began shows in it as the store
		// holds it now.
		mu.Lock()
		clear(left)
		mu.Unlock()
		next, _, err := readable(r.Store.Orphans())
		if err != nil {
			mu.Lock()
			failed = append(failed, err)
			mu.Unlock()
			break
		}
		orphans = next
	}
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	return n, errors.Join(failed...)
}

// candidate is a job the scheduler may start, and activeJob one it started.
type candidate struct {
	id     string
	app    string
	class  Class
	digest string
	// open are the source locators that carry no credential, and first is
	// the locator a transfer opens first. firstBound is that source's bound,
	// nil when it is open, and bounds those of all the job's sources.
	// account is the job's owner account, and meets reports whether this
	// job satisfies a bound of bytes fetched under an account. A job joins
	// another's transfer only when it could fetch that transfer's first
	// source itself and meets every bound of its sources [DL-R50, DL-R54].
	open       []string
	first      string
	firstBound *Bound
	bounds     []Bound
	account    string
	meets      func(b Bound, account string) bool
	// met holds meets' answers for the bounds of the transfers this
	// candidate could join, asked before schedule runs, by boundKey.
	met   map[string]bool
	order int
}

// boundKey names a bound of bytes fetched under account.
func boundKey(b Bound, account string) string {
	return b.Kind + "\x00" + b.Host + "\x00" + b.Credential + "\x00" + b.LocatorSHA256 + "\x00" + b.Account + "\x00" + account
}

// joinView is a running job's view for joins: its sources' bounds and the
// bounds of bytes it took from the archive or another record [DL-R54].
func (r *Runner) joinView(v candidate) candidate {
	if inherited := r.marksFor(v.id).inherited(); len(inherited) > 0 {
		v.bounds = append(slices.Clone(v.bounds), inherited...)
	}
	return v
}

// answerJoins asks, for each candidate, whether it meets every bound of each
// running job and each other candidate with its digest. It may call the
// applier's Check and runs outside Adopt's lock.
func answerJoins(cands []candidate, running []candidate) {
	for i := range cands {
		c := &cands[i]
		if c.digest == "" || c.meets == nil {
			continue
		}
		c.met = map[string]bool{}
		ask := func(a candidate) {
			if a.id == c.id || !sameDigest(c.digest, a.digest) {
				return
			}
			bounds := slices.Clone(a.bounds)
			if a.firstBound != nil {
				bounds = append(bounds, *a.firstBound)
			}
			for _, b := range bounds {
				k := boundKey(b, a.account)
				if _, ok := c.met[k]; !ok {
					c.met[k] = c.meets(b, a.account)
				}
			}
		}
		for _, a := range running {
			ask(a)
		}
		for _, a := range cands {
			ask(a)
		}
	}
}

type activeJob struct {
	view   candidate
	cancel context.CancelFunc
	paused bool
}

// candidates are the orphans Adopt may start now, in the store's order.
func (r *Runner) candidates(orphans []*job.Record, skip func(string) bool) []candidate {
	var out []candidate
	for i, o := range orphans {
		if skip(o.ID) || !r.adoptable(o) {
			continue
		}
		c := candidate{id: o.ID, app: r.appOf(o.ID), class: r.classOf(o), order: i}
		if Raised(o) {
			r.raisedRecords.Store(o.ID, true)
		}
		if spec, err := SpecOf(o); err == nil {
			c.digest = spec.Artifact.Digest
			c.account = r.ownerOf(o.ID).Account
			c.meets = r.joinMeets(o.ID, spec)
			for i, s := range byPriority(spec.Sources) {
				b, bound := sourceBound(s)
				if i == 0 {
					c.first = s.Locator
					if bound {
						c.firstBound = &b
					}
				}
				if bound {
					c.bounds = append(c.bounds, b)
				} else if s.Attrs[CredentialAttr] == "" {
					c.open = append(c.open, s.Locator)
				}
			}
		}
		out = append(out, c)
	}
	return out
}

// appOf names the app that submitted id, asked once per job.
func (r *Runner) appOf(id string) string {
	if r.AppOf == nil {
		return ""
	}
	if app, ok := r.apps.Load(id); ok {
		return app.(string)
	}
	app := r.AppOf(id)
	r.apps.Store(id, app)
	return app
}

// accountOf names the account of the app that submitted id, asked once per
// job.
func (r *Runner) accountOf(id string) string {
	if r.AccountOf == nil {
		return ""
	}
	if account, ok := r.accounts.Load(id); ok {
		return account.(string)
	}
	account := r.AccountOf(id)
	// A failed lookup answers empty, and is asked again next time.
	if account != "" {
		r.accounts.Store(id, account)
	}
	return account
}

// joins reports whether c may take its bytes from a's transfer instead of
// running its own: the same digest; c could fetch a's first source itself,
// naming an open one, or meeting a bound one's bound; and c meets the bound
// of every source a may take bytes from. Knowing a digest grants no bytes,
// and a transfer whose first source is another app's own server holds back
// nobody else's job. joins reads only the answers answerJoins took before
// the lock; an unanswered bound is not met. The store's reuse check decides
// again when the transfer ends [DL-R50, DL-R54].
func joins(c, a candidate) bool {
	if c.digest == "" || a.first == "" || !sameDigest(c.digest, a.digest) {
		return false
	}
	if a.firstBound == nil {
		if !slices.Contains(c.open, a.first) {
			return false
		}
	} else if !c.met[boundKey(*a.firstBound, a.account)] {
		return false
	}
	for _, b := range a.bounds {
		if !c.met[boundKey(b, a.account)] {
			return false
		}
	}
	return true
}

// schedule decides which candidates start now and which running jobs pause.
//
//   - A candidate that joins a running transfer waits for it and lends it its
//     class; when the transfer ends, the store's proven copy goes first
//     (DL-R28) and the bytes are fetched once [DL-R50].
//   - While an interactive job runs or waits, background jobs pause and none
//     starts [DL-R46].
//   - Free slots go to the highest class first. Within a class, an app
//     holding fewer slots goes first, then the app whose last start is
//     oldest. An app already holding half the slots yields to any other app
//     that waits [DL-R47].
//
// held names what holds each candidate that does not start: the transfer it
// joined, interactive work, or the downloads ahead of it [DL-R60].
func schedule(cands []candidate, active []activeJob, workers int, turns map[string]int) (starts []candidate, pauses []string, held map[string]string) {
	held = map[string]string{}
	running := make([]candidate, 0, len(active))
	class := map[string]Class{}
	slots := map[string]int{}
	used := 0
	for _, a := range active {
		if a.paused {
			continue
		}
		running = append(running, a.view)
		class[a.view.id] = a.view.class
		slots[a.view.app]++
		used++
	}
	var waiting []candidate
	for _, c := range cands {
		joined := false
		for _, a := range running {
			if joins(c, a) {
				joined = true
				if c.class.rank() < class[a.id].rank() {
					class[a.id] = c.class
				}
			}
		}
		if joined {
			held[c.id] = WaitShared
		} else {
			waiting = append(waiting, c)
		}
	}
	interactive := false
	for _, a := range running {
		interactive = interactive || class[a.id] == ClassInteractive
	}
	for _, c := range waiting {
		interactive = interactive || c.class == ClassInteractive
	}
	if interactive {
		for _, a := range running {
			if class[a.id] == ClassBackground {
				pauses = append(pauses, a.id)
				slots[a.app]--
				used--
			}
		}
		waiting = slices.DeleteFunc(waiting, func(c candidate) bool {
			if c.class == ClassBackground {
				held[c.id] = WaitInteractive
				return true
			}
			return false
		})
	}
	half := max(1, workers/2)
	turns = maps.Clone(turns)
	if turns == nil {
		turns = map[string]int{}
	}
	last := maxTurn(turns)
	first := func(x, y candidate) int {
		capped := func(c candidate) int {
			if slots[c.app] >= half {
				return 1
			}
			return 0
		}
		return cmp.Or(
			cmp.Compare(x.class.rank(), y.class.rank()),
			cmp.Compare(capped(x), capped(y)),
			cmp.Compare(slots[x.app], slots[y.app]),
			cmp.Compare(turns[x.app], turns[y.app]),
			cmp.Compare(x.order, y.order),
		)
	}
	for used < workers && len(waiting) > 0 {
		best := slices.MinFunc(waiting, first)
		starts = append(starts, best)
		slots[best.app]++
		last++
		turns[best.app] = last
		used++
		// A later candidate for the same bytes joins this one.
		waiting = slices.DeleteFunc(waiting, func(c candidate) bool {
			if c.id != best.id && joins(c, best) {
				held[c.id] = WaitShared
				return true
			}
			return c.id == best.id
		})
	}
	// What is left waits for a slot, behind every running job and every
	// job before it in the order the slots go [DL-R46, DL-R47].
	slices.SortStableFunc(waiting, first)
	for i, c := range waiting {
		held[c.id] = WaitAhead + ":" + strconv.Itoa(used+i)
	}
	return starts, pauses, held
}

// noteWaits gives the status the word naming what holds each unfinished job
// of this kind that is not moving: a host's hold or a retry's backoff for one
// the scheduler may not start yet, the scheduler's reason for one it did not
// start, and interactive work for one it paused. A slot held back for the
// disk's floor names the disk [DL-R60]. A job in left ended after the orphan
// read began: it keeps its meter, and its pause word while it was paused, so a
// resumed transfer carries its rate on [DL-R59].
func (r *Runner) noteWaits(orphans []*job.Record, active map[string]*activeJob, left map[string]bool, scheduled map[string]string, nearFloor bool) {
	words := map[string]string{}
	live := map[string]bool{}
	for _, o := range orphans {
		if o.Kind != Kind {
			continue
		}
		live[o.ID] = true
		if word := r.heldWord(o); word != "" {
			words[o.ID] = word
		}
	}
	for id, paused := range left {
		live[id] = true
		if paused && words[id] == "" {
			words[id] = WaitInteractive
		}
	}
	for id, word := range scheduled {
		if nearFloor && strings.HasPrefix(word, WaitAhead+":") {
			word = WaitDisk
		}
		words[id] = word
	}
	for id, a := range active {
		live[id] = true
		if a.paused {
			words[id] = WaitInteractive
		}
	}
	status := r.status()
	status.setWords(words)
	status.keepOnly(live)
}

// heldWord names what keeps o from starting before the scheduler looks at
// it: a host's Retry-After or cooldown for every one of its sources, the
// time a host asked its last attempt to wait, or its retry backoff. A word
// the record carries itself, such as a metered network's, is the record's
// to report [DL-N5].
func (r *Runner) heldWord(o *job.Record) string {
	if o.Delegated() || Waiting(o) != "" {
		return ""
	}
	now := time.Now()
	if until, server := r.hostsHeldUntil(o); !until.IsZero() {
		if server {
			return waitUntil(WaitServer, until)
		}
		return waitUntil(WaitRetry, until)
	}
	if until, ok := r.serverWaits.Load(o.ID); ok && now.Before(until.(time.Time)) {
		return waitUntil(WaitServer, until.(time.Time))
	}
	if at := RetryAfter(o); now.Before(at) {
		return waitUntil(WaitRetry, at)
	}
	return ""
}

func maxTurn(turns map[string]int) int {
	m := 0
	for _, t := range turns {
		m = max(m, t)
	}
	return m
}

// anyAdoptable reports whether the store now lists work Adopt has not tried.
func (r *Runner) anyAdoptable(tried map[string]bool) bool {
	orphans, _, err := readable(r.Store.Orphans())
	if err != nil {
		return false
	}
	for _, o := range orphans {
		if !tried[o.ID] && r.adoptable(o) {
			return true
		}
	}
	return false
}

// nextAdoptLook is the next time Adopt must look again without a store,
// class or raise change: the earliest held job that falls due, and the end of
// the adaptive pool's window while every slot runs and work waits. Zero when
// nothing is timed.
func (r *Runner) nextAdoptLook(orphans []*job.Record, skipped map[string]bool, waiting bool) time.Time {
	now := time.Now()
	var next time.Time
	for _, o := range orphans {
		if skipped[o.ID] {
			continue
		}
		if at, eligible := r.adoptionWait(o); eligible && now.Before(at) && (next.IsZero() || at.Before(next)) {
			next = at
		}
	}
	if waiting && r.Workers == 0 {
		window := r.PoolWindow
		if window <= 0 {
			window = DefaultPoolWindow
		}
		p := r.thePool()
		p.mu.Lock()
		end := p.at.Add(window)
		p.mu.Unlock()
		if next.IsZero() || end.Before(next) {
			next = end
		}
	}
	return next
}

// adoptable reports whether Adopt should run o now.
func (r *Runner) adoptable(o *job.Record) bool {
	now := time.Now()
	at, eligible := r.adoptionWait(o)
	return eligible && !now.Before(at)
}

// SweepSchedule reports download work ready now and the known time it can
// become ready without a store or cost change.
func (r *Runner) SweepSchedule(o *job.Record, now time.Time) (time.Time, bool) {
	if o.Kind != Kind || o.State.Terminal() {
		return time.Time{}, false
	}
	if o.State == job.StateTransferred {
		if path, portable := r.deliveryPath(o); path == "" || !portable {
			return time.Time{}, false
		}
		if o.Lease.Held(now) {
			return o.Lease.ExpiresAt.Time, false
		}
		return time.Time{}, true
	}
	if !o.Stranded() {
		return time.Time{}, false
	}
	at, eligible := r.adoptionWait(o)
	if !eligible {
		return time.Time{}, false
	}
	if o.Lease.Held(now) && o.Lease.ExpiresAt.After(at) {
		at = o.Lease.ExpiresAt.Time
	}
	if !now.Before(at) {
		return time.Time{}, true
	}
	return at, false
}

func (r *Runner) adoptionWait(o *job.Record) (time.Time, bool) {
	// Reconcile handles external transfers before adoption can claim them.
	if o.Kind != Kind || o.Delegated() {
		return time.Time{}, false
	}
	// The submitting machine handles destinations only it can reach.
	if spec, err := SpecOf(o); err == nil && r.refuseUnportableSink(spec.Sink) != nil {
		return time.Time{}, false
	}
	waiting := Waiting(o) != ""
	if waiting && r.networkHolds(o) {
		return time.Time{}, false
	}
	// Every condition must let the request through. An explicit server wait
	// takes precedence over that attempt's retry backoff [DL-R49, DL-R53].
	until, _ := r.hostsHeldUntil(o)
	var retry time.Time
	if server, ok := r.serverWaits.Load(o.ID); ok {
		retry = server.(time.Time)
	} else if !waiting {
		retry = RetryAfter(o)
	}
	if retry.After(until) {
		until = retry
	}
	return until, true
}

// hostsHeldUntil is the earliest time one of o's sources may be asked when
// every one is held now, and whether a host's Retry-After holds one of them;
// zero when a source is free.
func (r *Runner) hostsHeldUntil(o *job.Record) (time.Time, bool) {
	spec, err := SpecOf(o)
	if err != nil {
		return time.Time{}, false
	}
	var earliest time.Time
	anyServer := false
	for _, s := range spec.Sources {
		u, err := url.Parse(s.Locator)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
			return time.Time{}, false
		}
		var identity credentialIdentity
		if name := s.Attrs[CredentialAttr]; name != "" {
			identity = credentialIdentity{account: r.accountOf(o.ID), name: name}
		}
		until, server := hosts.until(hostKey(u), identity)
		if until.IsZero() {
			return time.Time{}, false
		}
		if earliest.IsZero() || until.Before(earliest) {
			earliest = until
		}
		anyServer = anyServer || server
	}
	return earliest, anyServer
}
