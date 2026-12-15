package download

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/openabstractions/abstraction-download/go/internal/sinkcheck"
	"github.com/openabstractions/abstraction-download/go/netcost"
	identity "github.com/openabstractions/abstraction-identity"
	job "github.com/openabstractions/abstraction-job/go"
	"github.com/openabstractions/abstraction-resource/go/wake"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

// Runner executes one download job: claim it, get the bytes, prove them, deliver
// them.
//
// Everything that must be identical across implementations lives here rather
// than in the Fetchers — hashing, resume, progress persistence, lease renewal,
// the final rename. That is what lets a transfer begun by one implementation be
// finished by a different one, which is the entire premise of the job layer.
type Runner struct {
	// abandoned remembers delegate handles this process has already told to
	// stop. A terminal record cannot be claimed, so there is nowhere durable to
	// write that fact -- and without it, every sweep would abandon the same job
	// again forever.
	abandoned sync.Map

	Store    job.Store
	Fetchers *Fetchers
	// Lifetime is how long after its creation a job keeps being retried
	// after transient failures; zero means DefaultLifetime.
	Lifetime time.Duration
	// Wake maintains resource wake while this runner owns a job. A service may
	// supply an operation-scoped holder backed by its authenticated journal.
	Wake job.Holder
	// Delegators are the implementations that do the work elsewhere — a system
	// service, a NAS daemon. Empty by default: nothing is delegated to unless
	// somebody registers something that can be delegated to.
	Delegators *Delegators

	// NotServing are systems this process was told never to use, whatever the
	// machine says — the operator's flag, which survives a Rebind because a
	// person switching a tier on in a window is answering a different question
	// from an operator running one supervisor deliberately a tier lower.
	NotServing []string

	// bound is the machine's answer the chain above was built from, so Rebind
	// can tell it has nothing to do without re-probing a share to find out.
	bound string

	// Credentials turns a credential NAME from a source into the headers that
	// authenticate it. The record only ever holds the name; see credentials.go.
	Credentials Credentials

	// Terminal lets this runner's owner end failures beyond the library's
	// refusals. Nil keeps Permanent alone. A matching error is recorded as
	// permanent and the record becomes failed, so class and state agree.
	Terminal func(error) bool

	// RecordCause writes the typed failure@2 payload beside failure@1. Off keeps
	// records byte-identical to other implementations' replay transcripts.
	RecordCause bool

	// Reach is asked for every host before a connection is opened to it, at the
	// same last moment a credential is resolved. Nil reaches everything.
	Reach Reach

	// Egress is the scheme policy for an application's downloads, applied to
	// each source and every redirect hop by the HTTP fetcher [DL-G1, DL-G3].
	// Nil applies none. A service sets it with Reach to Egress.Name and an
	// HTTP fetcher guarded by Egress.Address.
	Egress *Egress

	// Network is the cost source a job requiring network: unmetered waits on
	// [DL-N3]. Nil means this runner cannot honour the constraint, and such a
	// job is not now here (ErrNoNetworkCost).
	Network netcost.Source

	// SharedStore says the store this runner works may be written by machines
	// other than this one — a NAS share, an SMB mount. On such a store an
	// absolute sink is refused, because an absolute path names THIS machine's
	// filesystem and the record naming it was written by somebody else: the same
	// confused deputy the relative-sink containment closed, one spelling over.
	// A relative sink resolves under the store root and stays contained; an
	// absolute one is only ever legitimate for a caller writing to its own
	// machine, which is `dl -o` and never an adopted record. A supervisor sets
	// this; a bare runner leaves it off, which is what `dl` and a test want.
	SharedStore bool

	Owner string

	// LeaseTTL is how long a claim lasts. Short on purpose: a crashed owner's
	// job becomes available again after roughly this long, and the only cost of
	// a short TTL is more frequent renewals, which are one small file write.
	LeaseTTL time.Duration

	// PersistEvery is how much data may be transferred before the checkpoint is
	// written down. Everything past the last checkpoint is thrown away if this
	// process dies, so it trades re-downloaded bytes against record writes.
	// 8 MiB of re-download after a crash is cheap; fsyncing per chunk is not.
	PersistEvery int64

	// PersistInterval is the same trade measured in time, and it exists because
	// a byte threshold alone is silently wrong on a slow link: a real 313 MB
	// download killed after 12 seconds had 2 MB on disk and had checkpointed
	// NOTHING, because it had not yet reached 8 MiB. Ten minutes on a bad
	// connection would have saved nothing either — and a slow connection is
	// exactly when resuming matters most.
	//
	// It also keeps the lease alive. Renewal rides the same callback, so
	// without a time bound a transfer that is progressing slowly would let its
	// own lease expire and be adopted as an orphan while still running.
	PersistInterval time.Duration

	// SegmentFloor is the artifact size from which ranges are fetched in
	// adaptive segments: from 4 connections up to 16, within the per-host
	// cap, with free connections splitting the widest range still arriving
	// [DL-R55]. Connections sets the count below it, and Connections of one
	// keeps every artifact in one stream. Zero means DefaultSegmentFloor,
	// 256 MiB.
	SegmentFloor int64
	// SegmentWindow is how long each throughput measurement of the segment
	// count runs. Zero means DefaultSegmentWindow, 2 s.
	SegmentWindow time.Duration

	// Connections is how many ranges of one artifact this owner fetches at once.
	// One is the old behaviour exactly: one connection, appending, hashing as it
	// writes. Anything above one is still ONE owner holding ONE lease — see
	// parallel.go.
	Connections int

	// SilenceBudget is how long a phase that reports nothing may run before this
	// owner stops holding the lease.
	//
	// It exists because the lease TTL cannot answer two questions at once. Thirty
	// seconds is the right answer to "how fast do we notice a dead owner" and the
	// wrong answer by an order of magnitude to "how long is a silence
	// acceptable" — a 40 GB verify is minutes of local CPU with nothing to
	// report to a network, and it is not a stall. See keeper.go and
	// docs/stall-detection.md@8d413b3b.
	SilenceBudget time.Duration

	// DeliverEach takes delivery of each job Adopt finishes as soon as it
	// finishes, with the checks TakeDeliveryAll applies. A service that closes
	// out finished work on every sweep sets it: without it a file finished
	// first stays TRANSFERRED until the last file of the sweep has arrived.
	// Ten picture-model files submitted together once showed one complete for
	// five minutes while the second sat finished on disk behind a 3.8 GB third.
	DeliverEach bool

	// Workers fixes how many jobs Adopt runs at once. Zero lets the pool
	// adapt between PoolMin and PoolMax jobs with the total throughput
	// [DL-R58]. Each job still runs under its own claim and lease, so a small
	// file finishes while a large one is still transferring.
	Workers int
	// PoolWindow is how long the adaptive pool measures between decisions.
	// Zero means DefaultPoolWindow.
	PoolWindow time.Duration
	// SpaceAboveFloor reports how many bytes the volume holding folder has
	// above the disk's floor (DL-R45), and whether it could tell. The
	// adaptive pool falls back to PoolMin near the floor. Nil never does.
	SpaceAboveFloor func(folder string) (int64, bool)

	// Archive is checked before the sources of a job that names its SHA-256,
	// and keeps a copy of what the sources delivered [DL-R44]. Nil checks
	// none.
	Archive        DownloadArchive
	archiveRestore bool
	// CheckWriteSpace is a managed profile's local free-space floor check. It
	// is asked for a known size's remaining bytes before writing, and for each
	// floorStep bytes of a stream whose size is unknown [DL-R45].
	CheckWriteSpace func(folder string, additional int64) error

	// Classes are the classes the runtime set for accepted jobs, ahead of each
	// record's own schedule@1 [DL-R46]. Nil uses the records' alone.
	Classes *Classes
	// Raises are the person's raises whose records do not carry them yet
	// (DL-O3). Nil keeps none; a record's own raise still counts.
	Raises *Raises
	// raisedRecords are the jobs a look found raised in their records,
	// outside their app's four interactive jobs [DL-R52].
	raisedRecords sync.Map
	// AppOf names the app that submitted job id, for fairness between apps
	// [DL-R47]. Nil, or an empty answer, puts the job with every other job
	// whose app is unknown.
	AppOf func(id string) string
	// AccountOf names the account of the app that submitted job id: the
	// account whose named credentials the job's requests carry. A host's
	// 429 holds one credential of one account [DL-R53]. Nil, or an empty
	// answer, names this process's own account.
	AccountOf func(id string) string

	// Proven learns of each file this runner proved against a SHA-256 and
	// delivered to its final path, from the sources or the archive
	// [DL-R51]. It must return at once and never fails the job: the runtime
	// queues the file for OA's model packer. Nil tells nobody.
	Proven func(ProvenDelivery)

	// Logf writes one line to the runtime's log, such as an app's interactive
	// job read as normal [DL-R52]. Nil writes nothing.
	Logf func(format string, args ...any)

	// capped remembers jobs already logged as read normal past an app's
	// interactive bound, so each writes one line [DL-R52].
	capped sync.Map
	// accounts caches AccountOf, which a job never changes.
	accounts sync.Map

	// OwnerOf names the program and account the job provider authenticated
	// as job id's owner. A job takes another job's proven file when both
	// have the same owner, or when it meets the file's provenance [DL-R54].
	// Nil gives every job the same unnamed owner, which rule 1 never
	// matches.
	OwnerOf func(id string) identity.Subject
	// AccountKey is the archive key of owner's account: the runtime's own
	// account through LocalAccountKey, or the machine service's key for each
	// account. It tags the credential bounds the archive keeps, so only that
	// account on that machine meets them [DL-R54]. Nil, or false, tags
	// nothing, and credentialed bytes in the archive are reused by no job.
	AccountKey func(owner identity.Subject) ([]byte, bool)
	// CheckCredential reports, without reading a secret, whether job id may
	// apply src's credential to host now: the applier's Check. A job takes
	// bytes fetched with a credential only while it allows the job's own
	// source naming it [DL-R54]. Nil allows every job this runner runs.
	CheckCredential func(id string, src Source, host string) error

	// OrdersSources reports that job id is a request OA built itself:
	// Setup, Catalog and model downloads, submitted by one of OA's own
	// programs. Its sources are tried by their measured rate and health,
	// and the archive goes after them when it is clearly slower [DL-R56].
	// Nil orders no job: every job keeps its own order [DL-S15].
	OrdersSources func(id string) bool
	// ClassifyModelMember recognizes the runtime's accepted offer or
	// compiled model-owner digest (DL-R61). A nil lookup confirms nothing.
	ClassifyModelMember func(context.Context, string, Artifact) (ModelArchiveMember, error)

	// Live is the live rate, ETA and waiting word of each job this
	// runner holds or schedules, for the service's observation [DL-R59,
	// DL-R60]. Nil keeps them in a status of the runner's own.
	Live      *LiveDownloads
	ownStatus atomic.Pointer[LiveDownloads]

	// moved counts every byte this runner's transfers wrote, for the
	// adaptive pool [DL-R58].
	moved atomic.Int64
	// jobs is the adaptive pool, made on first use.
	jobs     *pool
	poolOnce sync.Once
	// workFolder is the folder a managed job last wrote its partial in.
	workFolder atomic.Value
	// hashes keeps the rolling hash of single streams this process
	// stopped, so a resume continues it in place of reading the prefix
	// again [DL-R2].
	hashes hashStates

	// serverWaits holds, per job id, the time its last attempt's host asked
	// for no request before [DL-R49].
	serverWaits sync.Map
	// apps caches AppOf, and owners OwnerOf, which a job never changes.
	apps   sync.Map
	owners sync.Map
	// marks holds each running job's provenance marks [DL-R54].
	marks sync.Map
	// claims holds, per job id, the epoch this runner's Run holds while it
	// runs, for a waiter to tell this runner's outcome from another's.
	claims sync.Map
	// landTrace and syncLanded are test hooks a segmented transfer reads when
	// it starts; see progress.
	landTrace  func(landEvent)
	syncLanded func(*os.File) error
	landClock  func() time.Time
	// joinChecks keeps credential Checks for join decisions briefly.
	joinChecks credentialCheckCache
}

func NewRunner(store job.Store, owner string) *Runner {
	return &Runner{
		Store:        store,
		Fetchers:     DefaultFetchers(),
		Delegators:   NewDelegators(),
		Credentials:  EnvCredentials{},
		Owner:        owner,
		LeaseTTL:     30 * time.Second,
		PersistEvery: 8 << 20,
		Connections:  DefaultConnections,
		// Comfortably inside LeaseTTL, so the lease is renewed several times
		// over before it could lapse.
		PersistInterval: 5 * time.Second,
		SilenceBudget:   DefaultSilenceBudget,
	}
}

// Run claims the job and takes it as far as it can. A stop is not a catastrophe:
// the checkpoint is on disk, the lease will expire, and the next runner picks
// the job up from the last proven byte.
func (r *Runner) Run(ctx context.Context, id string) error {
	rec, err := r.Store.Claim(id, r.Owner, r.LeaseTTL)
	if err != nil {
		return err
	}
	epoch := rec.Lease.Epoch
	r.claims.Store(id, epoch)
	defer r.claims.CompareAndDelete(id, epoch)
	// The job's requests carry its account's credentials [DL-R53].
	ctx = withAccount(ctx, r.accountOf(id))
	holder := r.Wake
	if holder == nil {
		holder = resourceWakeHolder{}
	}
	if scoped, ok := holder.(interface{ ForOperation(string) job.Holder }); ok {
		holder = scoped.ForOperation(rec.ID)
	}
	awake := job.KeepAwakeVia(holder, r.Store, rec)
	defer awake.Release()
	if why := awake.Why(); why != nil && !errors.Is(why, job.ErrNoLease) {
		slog.Warn("download: keep-awake refused; the PC may sleep during this download", "job", rec.ID, "app", rec.Lease.Owner, "reason", why)
	}

	defer r.forgetJob(id)
	// The job's live rate is measured from its bytes, and the host waits
	// its requests meet name what holds it [DL-R59, DL-R60].
	status := r.status()
	meter := status.begin(id, rec.Progress.Done, rec.Progress.Total)
	ctx = withHostWait(ctx, func(word string) { status.hold(id, word) })
	err = r.run(ctx, rec, epoch)
	meter.stop(status.clock())
	if err == nil || Permanent(err) {
		status.end(id)
		// A job that ended keeps no raise, however it ended (DL-O3).
		r.Raises.settle(id)
	}
	if err != nil {
		// A stopped host leaves work immediately recoverable. Its lifetime
		// ending supplies no evidence that the source needs retry backoff.
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return errors.Join(err, r.release(id, epoch))
		}
		// Record why, so a human reading the job later does not have to find
		// the log of a process that no longer exists — and record whether this
		// is over. A refusal that stays adoptable is fetched again on every
		// sweep for as long as the store exists, and nothing waiting on the
		// record can ever stop waiting. So a refused write travels back with the
		// failure: it is the only way the caller learns that the record it will
		// go on to read says nothing about any of this.
		if errors.Is(err, ErrWaiting) {
			// Waiting is not a failure. The record says what it waits for, the
			// bytes proven so far stay checkpointed, and the lease goes back so
			// the work reads pending while nothing moves [DL-N4, DL-N5].
			word := waitingWord(err)
			_, wrote := r.Store.Update(id, epoch, func(rr *job.Record) error {
				setWaiting(rr, word)
				return nil
			})
			if letGo := r.release(id, epoch); wrote != nil || letGo != nil {
				return errors.Join(wrote, letGo)
			}
			return err
		}
		if r.Terminal != nil && r.Terminal(err) {
			err = Terminal(err)
		}
		// A retryable failure whose next attempt would start after the
		// caller's deadline or the job's lifetime ends the job instead.
		if !Permanent(err) {
			err = r.endRetries(ctx, rec, err)
		}
		// A host that asked for a wait decides when this job is tried
		// again, in place of the backoff [DL-R49].
		if until := serverWait(err); !until.IsZero() {
			r.serverWaits.Store(id, until)
		}
		_, wrote := r.Store.Update(id, epoch, func(rr *job.Record) error {
			clearWaiting(rr)
			if Permanent(err) {
				rr.State = job.StateFailed
			}
			if werr := setFailure(rr, err); werr != nil {
				return werr
			}
			if r.RecordCause {
				setFailureCause(rr, err)
			}
			return nil
		})
		// And let go. This owner has stopped working, so holding the lease until
		// it lapses only makes the job unadoptable while nobody is moving any
		// bytes — and it makes a waiting requester unable to tell "failed" from
		// "still going", because both look like a job somebody holds.
		letGo := r.release(id, epoch)
		if wrote != nil || letGo != nil {
			return errors.Join(err, wrote, letGo)
		}
		return err
	}
	// Let go. The bytes are delivered and proven, and the only thing left is for
	// whoever wanted them to say so — which means claiming this job. Holding the
	// lease until it lapses blocks exactly that, and it blocked it silently: the
	// requester's acknowledgement was refused, gave up quietly, and a finished
	// job sat on a NAS marked "waiting to be taken delivery of" forever.
	return r.release(rec.ID, epoch)
}

// resourceWakeHolder supplies Job's return type around the resource-owned lease.
type resourceWakeHolder struct{}

func (resourceWakeHolder) Hold(who, why string) (job.Held, error) {
	return (wake.Holder{}).Hold(who, why)
}

// release hands the lease back, and takes a terminal record as already released.
//
// Arriving at CANCELLED or FAILED is itself the letting go: nothing may claim a
// finished job, so there is no holding left to give up, and the store refuses
// every write from that epoch including the one that would say so. That refusal
// is the job layer's declared contract in three languages, so the caller either
// duplicates its table of terminal states or asks and believes the answer —
// and a copy of somebody else's state table is a copy that drifts.
//
// Every other refusal is real. Discarding them is how four days of cancelled
// downloads sat holding a lease nobody was using and nothing said a word.
func (r *Runner) release(id string, epoch int64) error {
	if err := r.Store.Release(id, epoch); err != nil && !errors.Is(err, job.ErrTerminal) {
		return err
	}
	return nil
}

func (r *Runner) run(ctx context.Context, rec *job.Record, epoch int64) error {
	// Apply retained intent before starting work. During work, checkpoints and
	// a bounded observer cover both active transfers and quiet source requests.
	if want := rec.Wants(); want != job.WantRun {
		return r.honour(want, rec.ID, epoch)
	}

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	// Written by the observer and by a worker, whichever notices intent first.
	// Lock-free because the keeper is one of them, and a keeper that waits on a
	// lock renews nothing — the same reason observe takes none.
	var asked atomic.Pointer[job.Want]
	intent := func(w job.Want) { asked.Store(&w); stop() }
	finishIntentWatch := r.watchRunIntent(ctx, rec.ID, epoch, intent, stop)
	defer finishIntentWatch()

	spec, err := SpecOf(rec)
	if err != nil {
		return err
	}
	// A declared size is the live total before any byte moves [DL-R59].
	r.meterOf(rec.ID).setTotal(spec.Artifact.Size)
	if spec.ArchiveOnly && (!r.archiveRestore || !validArchiveRestore(rec.ID, spec)) {
		return Terminal(errors.New("download: invalid private archive restore"))
	}
	// This requirement reserves execution for a recoverable external handoff.
	// An unavailable adapter leaves accepted work retryable; local adoption
	// cannot discharge the downstream promise by marking it permanently failed.
	if has(rec.Requires, string(CapRecoverableSubmission)) {
		if refused := r.Delegators.refusal(rec.ID); refused != nil {
			return refused
		}
		return ErrRecoverableSubmissionUnavailable
	}
	// Whatever this store has already proven goes ahead of every source the
	// record names. On the machine that adopts a delegated job that is the
	// delegate's own earlier delivery, which the submitter cannot see and the
	// record therefore cannot name.
	//
	// Only the files this job may take are offered, and each source that may
	// deliver bytes is recorded before it is opened [DL-R54].
	for i := range spec.Sources {
		spec.Sources[i].index = i + 1
	}
	recordSpec := spec
	recordSpec.Sources = slices.Clone(spec.Sources)
	// OA tries the sources of a request it built itself by their measured
	// rate and health; an app's own order is kept [DL-S15, DL-R56].
	if r.ordersSources(rec.ID) {
		spec.Sources = orderSources(spec.Sources)
	}
	sources, hints := reuseSources(spec.Sources)
	spec.Sources = sources
	marks := r.startMarks(rec, recordSpec, epoch)
	defer r.marks.Delete(rec.ID)
	var storeCopies []Source
	if !spec.ArchiveOnly {
		storeCopies = append(r.provenFor(rec, spec), hints...)
	}

	// A network constraint is evaluated before anything is opened, and its
	// gate rides the context so every later open asks it again [DL-N3].
	gctx, gate, err := r.gateNetwork(withEgress(ctx, r.Egress, spec.Artifact.Digest), rec, spec)
	if err != nil {
		return err
	}
	defer gate.stop()
	// This attempt is now the record's last one, and an earlier attempt's
	// failure no longer describes it. Left in place, that failure charged
	// retry backoff to this attempt however it ended: a runtime stopped for an
	// upgrade released the work and its successor waited out a minute of
	// backoff for a failure from two attempts before [JOB-B2]. The failure
	// that ends this attempt, if any, is recorded again when it ends.
	r.serverWaits.Delete(rec.ID)
	// A class the runtime set is written into the record under this lease,
	// so a restarted runtime reads it from the record [DL-R46].
	class, classSet := r.Classes.get(rec.ID)
	classSet = classSet && class != ClassOf(rec)
	// A raise the runtime keeps goes into the record under this lease too,
	// and the runtime then forgets it [DL-O3].
	raise := r.Raises.Has(rec.ID) && !Raised(rec)
	if Waiting(rec) != "" || LastFailure(rec) != nil || classSet || raise {
		if _, err := r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
			clearWaiting(rr)
			clearFailure(rr)
			if classSet {
				SetClass(rr, class)
			}
			if raise {
				setRaised(rr)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	if raise || Raised(rec) {
		r.Raises.settle(rec.ID)
	}

	// The record's paths may be relative to the store, which is what lets the
	// same record be worked on by this machine or by a NAS that mounts the store
	// somewhere else entirely. Resolve once, here, and everything below deals in
	// paths that are real on this machine.
	partial, final, resolveErr := LocalSink(r.Store, rec.ID, spec.Sink)
	// Network admission and a standing-authorized record write may wait.
	// Read the checked sink evidence after them, before any sink changes.
	checkSink := sinkcheck.LegacySinkCheck(ctx, rec.ID, spec.Sink.Partial, spec.Sink.Final)
	checkedSink := false
	if checkSink != nil {
		if checkedSink, err = checkSink(); err != nil {
			return err
		}
	}
	if resolveErr != nil {
		return resolveErr
	}
	if err := r.refuseUnportableSink(spec.Sink); err != nil {
		return err
	}
	if !checkedSink {
		if err := os.MkdirAll(filepath.Dir(partial), 0o755); err != nil {
			return err
		}
	}
	r.cleanReuseStages(ctx, rec.ID, partial, epoch)
	if managedSink(rec, spec) {
		r.workFolder.Store(filepath.Dir(partial))
	}
	if err := r.adoptEndedPartial(ctx, rec, spec, epoch, partial); err != nil {
		return err
	}
	spaceCheck := r.managedSpaceCheck(rec, spec)
	if spaceCheck != nil {
		have, err := resumable(rec, partial)
		if err != nil {
			return err
		}
		if err := spaceCheck(filepath.Dir(partial), max(0, spec.Artifact.Size-have.Total())); err != nil {
			if rec.Progress.Done > 0 && errors.Is(err, ErrDiskFloor) {
				return spaceWait{err.Error()}
			}
			return err
		}
	}

	// A run that starts from proven bytes cannot prove them against the digest
	// until the end; a mismatch then restarts from zero instead of ending the job.
	resumed := rec.Progress.Done > 0
	var (
		total       int64
		got         string
		seen        Validators
		ranged      bool
		stage       *reuseFile
		reuseFailed bool
		prior       reusePartial
	)
	archived, filled, kept, err := r.fromArchive(ctx, rec, spec, epoch, partial)
	if kept {
		// The sources continue bytes the archive copied; a mismatch then
		// restarts from zero, as any resumed prefix does [DL-R40, DL-R57].
		resumed = true
	}
	switch {
	case err != nil:
	case filled:
		// The archive verified every byte against the digest.
		total, got, resumed = archived, spec.Artifact.Digest, false
	case ctx.Err() != nil:
		err = ctx.Err()
	case spec.ArchiveOnly:
		err = Terminal(ErrArchiveRestoreUnavailable)
	default:
		if len(storeCopies) > 0 {
			prior = observeReusePartial(ctx, r.Store, rec.ID, partial)
		}
		stage, err = r.placeProven(gctx, rec, spec, epoch, partial, storeCopies)
		reuseFailed = err != nil
		defer r.closeReuseFile(rec.ID, stage)
		if fencing(err) || errors.Is(err, job.ErrNotFound) || errors.Is(err, ErrStalled) {
			return err
		}
		if stage != nil {
			total, got = stage.size, stage.digest
		} else if err == nil {
			total, got, seen, ranged, err = r.transfer(gctx, rec, spec, epoch, partial, intent)
		}
	}
	if fence := finishIntentWatch(); fence != nil {
		return fence
	}
	if want := asked.Load(); want != nil {
		// Stopping because somebody asked is not a failure, and must not be
		// recorded as one — the cancelled context surfaces here as an error, and
		// letting it through would write "context canceled" into a record a
		// person is looking at to see that their own button worked.
		//
		// The stopped stream persists its synced ranges before returning. Surface
		// a failed checkpoint separately from the requested state transition.
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			return errors.Join(r.honour(*want, rec.ID, epoch), err)
		}
		return r.honour(*want, rec.ID, epoch)
	}
	if err != nil {
		// The parallel path's total counts ranges and is no prefix; its range
		// set is already recorded by progress.record.
		if !reuseFailed {
			if !ranged {
				r.keepProven(rec.ID, epoch, total, seen)
			}
			removeEmptyPartial(partial)
		}
		if gate.held() || errors.Is(err, ErrWaiting) {
			if (gate != nil && gate.unavailable.Load()) || errors.Is(err, ErrNetworkUnavailable) {
				return ErrNetworkUnavailable
			}
			return ErrWaiting
		}
		return err
	}

	// Length before digest: a short transfer has a more useful error message
	// than "the hash is wrong".
	if spec.Artifact.Size > 0 && total != spec.Artifact.Size {
		if !ranged {
			r.keepProven(rec.ID, epoch, total, seen)
		}
		reason := ErrShortTransfer
		if total > spec.Artifact.Size {
			reason = ErrOversize
		}
		return fmt.Errorf("%w: got %d bytes, expected %d", reason, total, spec.Artifact.Size)
	}

	if want := spec.Artifact.Digest; want != "" {
		// Compare the hex, not the label.
		//
		// A real 1.5 GB download of CORRECT bytes was rejected here because
		// Lemonade wrote the digest bare and this side builds "sha256:<hex>":
		// the error read "got sha256:1fc70f… want 1fc70f…", the same digest
		// twice. Spec.Validate refuses a bare digest at submission, but an
		// application that writes records through its own implementation never
		// passes through it — and the job layer must not parse a spec to check,
		// because that opacity is what lets download evolve without a schema
		// change in three languages.
		//
		// So the writer is wrong and is being fixed, and this is liberal anyway.
		// Throwing away bytes that match, over a prefix, is the worst possible
		// trade: the check exists to refuse wrong bytes, and refusing right ones
		// costs exactly what it was built to save.
		if !sameDigest(got, want) {
			// Do not keep bytes that failed. Leaving them would mean the next
			// runner resumes onto a prefix already known to be wrong — and if
			// either half is refused the record still claims bytes that are
			// gone, which is the same resume by a worse route, so both refusals
			// go back with the mismatch.
			swept := os.Remove(partial)
			_, cleared := r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
				rr.Progress.Done = 0
				return setCheckpoint(rr, Checkpoint{})
			})
			mismatch := fmt.Errorf("%w: got %s, want %s", ErrDigestMismatch, got, want)
			if resumed {
				mismatch = fmt.Errorf("%w: %w", ErrResumedMismatch, mismatch)
			}
			return errors.Join(mismatch, swept, cleared)
		}
	}

	if stage == nil && !filled {
		r.hashes.keepDigest(rec.ID, partial, got)
	}

	// Delivery renames the proven bytes into place, and copies them when the
	// destination is on another volume. The keeper holds the lease while that
	// work reports progress and lets go before the record write. A reused
	// stage holds its own lease in deliverReuse.
	// The archive copies from the delivered result afterwards and never
	// holds a second local copy.
	var member ModelArchiveMember
	var bounds []Bound
	if !filled && r.Archive != nil {
		if found, err := r.modelArchiveMember(ctx, rec.ID, Artifact{Digest: spec.Artifact.Digest, Size: total}); err == nil {
			member = found
		} else if r.Logf != nil {
			r.Logf("download %s: archive membership unread, kept as an ordinary copy: %v", rec.ID, err)
		}
	}
	if stage != nil {
		want, err := r.deliverReuse(ctx, rec.ID, epoch, stage, final, spaceCheck, checkSink)
		if err != nil {
			return err
		}
		if want != job.WantRun {
			return r.honour(want, rec.ID, epoch)
		}
	} else {
		fctx, finish := r.keep(ctx, rec.ID, epoch)
		err := deliverReporting(fctx, partial, final, total, spaceCheck, checkSink, finish.beat)
		if fence := finish.stop(); fence != nil {
			return fence
		}
		if err != nil {
			return err
		}
	}

	// A confirmed model member's chosen archive record is written before the
	// job publishes its delivery, so a stop between the two leaves the copy
	// queued.
	bounds = r.stampAccount(rec.ID, spec.Artifact.Digest, marks.bounds(recordSpec))
	members, isMembers := r.Archive.(ModelMemberArchive)
	confirmed := isMembers && member != ModelArchiveUnconfirmed && !filled && spec.Artifact.Digest != ""
	if confirmed {
		members.KeepModelMember(rec.ID, final, spec.Artifact.Digest, bounds, member == ModelArchivePinned)
	}

	// Transferred, not complete: the bytes are here and proven, but whoever
	// wanted them has not said so yet. See job.StateTransferred.
	_, err = r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
		rr.Progress.Done = total
		if rr.Progress.Total == 0 {
			rr.Progress.Total = total
		}
		rr.Progress.UpdatedAt = job.At(time.Now())
		rr.State = job.StateTransferred
		clearFailure(rr)
		clearWaiting(rr)
		marks.record(rr)
		return setCheckpoint(rr, Checkpoint{VerifiedPrefix: total, Validators: seen})
	})
	if err == nil && stage != nil {
		r.removeReusedPartial(rec.ID, prior)
	}
	if err == nil && !confirmed && !filled && r.Archive != nil && spec.Artifact.Digest != "" {
		if bounded, ok := r.Archive.(BoundedArchive); ok {
			bounded.KeepBounded(rec.ID, final, spec.Artifact.Digest, bounds)
		} else {
			r.Archive.Keep(rec.ID, final, spec.Artifact.Digest)
		}
	}
	if err == nil {
		r.tellProven(rec.ID, final, spec.Artifact.Digest, total, bounds, member)
	}
	return err
}

// ModelArchiveMember names the runtime's trusted source of DL-R61 membership.
type ModelArchiveMember uint8

const (
	ModelArchiveUnconfirmed ModelArchiveMember = iota
	ModelArchivePinned
	ModelArchiveAcceptedOffer
)

func (r *Runner) modelArchiveMember(ctx context.Context, id string, artifact Artifact) (ModelArchiveMember, error) {
	if r.ClassifyModelMember == nil || !contentdigest.Valid(artifact.Digest) {
		return ModelArchiveUnconfirmed, nil
	}
	return r.ClassifyModelMember(ctx, id, artifact)
}

// ProvenDelivery is a file a runner proved and delivered: the job Operation,
// the absolute Path it was delivered to, its "sha256:" Digest and Size, and
// the App that submitted the job when the runner knows it [DL-R51]. Bounds
// is the provenance the archive keeps with a copy of these bytes [DL-R54];
// empty is open.
type ProvenDelivery struct {
	Operation string
	Path      string
	Digest    string
	Size      int64
	App       string
	Bounds    []Bound
	// ModelMember carries the same decision that selected the archive writer.
	ModelMember ModelArchiveMember
}

// tellProven gives Proven a delivered file whose digest is a SHA-256. A
// Proven that panics is recovered: the job's outcome is already written.
func (r *Runner) tellProven(id, final, digest string, size int64, bounds []Bound, member ModelArchiveMember) {
	if r.Proven == nil || !strings.HasPrefix(digest, "sha256:") || !filepath.IsAbs(final) {
		return
	}
	defer func() {
		//unchecked: a hook that panicked learns nothing more; the delivered job stands
		recover()
	}()
	r.Proven(ProvenDelivery{Operation: id, Path: final, Digest: digest, Size: size, App: r.appOf(id), Bounds: slices.Clone(bounds), ModelMember: member})
}

func (r *Runner) managedSpaceCheck(rec *job.Record, spec Spec) func(string, int64) error {
	if managedSink(rec, spec) && spec.Artifact.Size > 0 {
		return r.CheckWriteSpace
	}
	return nil
}

// managedFloorCheck is the space check for a managed download whose size is
// unknown. It is admitted, and its writes ask for floorStep bytes at a time,
// so it stops before the disk falls below the runtime's floor [DL-R45].
func (r *Runner) managedFloorCheck(rec *job.Record, spec Spec) func(string, int64) error {
	if managedSink(rec, spec) && spec.Artifact.Size <= 0 {
		return r.CheckWriteSpace
	}
	return nil
}

func managedSink(rec *job.Record, spec Spec) bool {
	return spec.Sink.Partial == "work/"+rec.ID && spec.Sink.Final == "results/"+rec.ID
}

// keepProven writes down what a failed attempt reached, before the failure is
// recorded.
//
// The periodic checkpoint fires on a byte count or an interval, so a transfer
// that stops before the first one has proven nothing as far as the store is
// concerned — and the next owner re-fetches bytes that are sitting on the disk
// in front of it. That is a rounding error on a 64-byte scenario and the entire
// product on a 40 GB model over a link that drops every ten minutes.
//
// The prefix is added to the ranges the record already holds, so a plan that
// filled holes keeps every range past the prefix and the checkpoint only grows
// [DL-R14]. prefix is bytes [0, prefix) proven contiguously from zero; the
// parallel path proves a set and writes it itself, so it never calls this.
func (r *Runner) keepProven(id string, epoch, prefix int64, seen Validators) {
	if prefix <= 0 {
		return
	}
	//unchecked: the failure being returned is the result; a refused checkpoint leaves the previous one standing.
	_, _ = r.Store.Update(id, epoch, func(rr *job.Record) error {
		cp, err := CheckpointOf(rr)
		if err != nil {
			return err
		}
		have, err := cp.Proven()
		if err != nil {
			return err
		}
		next, err := have.Add(0, prefix)
		if err != nil {
			return err
		}
		if next.Total() <= have.Total() {
			return nil
		}
		if seen.Empty() && !seen.Weak {
			seen = cp.Validators
		}
		rr.Progress.Done = next.Total()
		rr.Progress.UpdatedAt = job.At(time.Now())
		return setCheckpoint(rr, Checkpoint{Verified: next, Validators: seen})
	})
}

// transfer gets the bytes and returns how many of the artifact are now on disk,
// with its digest if the transfer was in a position to compute one.
//
// ranged reports that the parallel path ran. Its total counts every proven range
// and is no prefix, and progress.record has already written its range set, so
// the caller must not checkpoint that total as a prefix.
//
// A run that appends to the end of the file hashes as it writes, which is what
// this layer has always done. A gapped plan cannot: sha256 is order-dependent
// and a range landing at 1 GB says nothing about the bytes before it. That one
// is hashed in a second pass, here, where the choice between the two is made
// and both answers come out the same shape.
func (r *Runner) transfer(ctx context.Context, rec *job.Record, spec Spec, epoch int64, partial string, intent func(job.Want)) (total int64, sum string, seen Validators, ranged bool, err error) {
	// A retry after the bytes were proven and hashed in this process reads
	// none of them again while the partial is the file that was hashed.
	if size := spec.Artifact.Size; size > 0 && spec.Artifact.Digest != "" {
		if have, herr := resumable(rec, partial); herr == nil && have.VerifiedPrefix() == size {
			if d := r.hashes.digestOf(rec.ID, partial, size); d != "" && sameDigest(d, spec.Artifact.Digest) {
				if cp, cerr := CheckpointOf(rec); cerr == nil {
					seen = cp.Validators
				}
				return size, d, seen, false, nil
			}
		}
	}
	serving, p, ranged := r.rangePlan(ctx, rec, spec)
	if ranged {
		var have Ranges
		if have, err = resumable(rec, partial); err != nil {
			return 0, "", seen, ranged, err
		}
		var cp Checkpoint
		if cp, err = CheckpointOf(rec); err != nil {
			return 0, "", seen, ranged, err
		}
		total, err = r.parallel(ctx, rec, epoch, partial, serving, p, have, carriedValidators(cp), intent)
		// A source replaced the artifact since the proven ranges were taken.
		// They are of the old version, so the run starts again from byte zero
		// under whatever the new one names, once. The record forgets them
		// first, as the single stream's restart does: a successor taking over
		// before the restart proves a range would otherwise keep them beside
		// the new version's bytes [DL-V2].
		if errors.Is(err, ErrVersionChanged) && ctx.Err() == nil {
			if _, err = r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
				rr.Progress.Done = 0
				rr.Progress.UpdatedAt = job.At(time.Now())
				return setCheckpoint(rr, Checkpoint{})
			}); err != nil {
				return 0, "", seen, ranged, err
			}
			r.meterOf(rec.ID).restart(0)
			if check := r.managedSpaceCheck(rec, spec); check != nil {
				if err := truncate(partial, 0); err != nil {
					return 0, "", seen, ranged, err
				}
				if err := check(filepath.Dir(partial), spec.Artifact.Size); err != nil {
					return 0, "", seen, ranged, err
				}
			}
			total, err = r.parallel(ctx, rec, epoch, partial, serving, p, nil, Validators{}, intent)
		}
		if err != nil || total != p.size {
			return total, "", seen, ranged, err
		}
	} else if total, sum, seen, err = r.stream(ctx, rec, spec, epoch, partial, intent); err != nil {
		return total, "", seen, ranged, err
	}
	if sum != "" || spec.Artifact.Digest == "" {
		return total, sum, seen, ranged, nil
	}
	hctx, keep := r.keep(ctx, rec.ID, epoch)
	_, sum, err = hashFile(hctx, partial, func(int64, int64) { keep.beat() })
	if ferr := keep.stop(); ferr != nil {
		return total, "", seen, ranged, ferr
	}
	return total, sum, seen, ranged, err
}

// stream is one connection per gap, appending or filling holes, and hashing as
// it writes when the plan allows.
//
// The plan decides everything: which bytes are already proven, which version of
// the artifact they came from, how much of the tail has to be cut off, and
// which holes are left to ask for. See planResume.
func (r *Runner) stream(ctx context.Context, rec *job.Record, spec Spec, epoch int64, partial string, onIntent func(job.Want)) (int64, string, Validators, error) {
	var seen Validators
	cp, err := CheckpointOf(rec)
	if err != nil {
		return 0, "", seen, err
	}
	plan, err := planResume(partial, cp, spec.Artifact.Size)
	if err != nil {
		return 0, "", seen, err
	}

	// A single stream this process stopped, such as one paused, left its
	// rolling hash over exactly its proven prefix. It is taken before the
	// file is touched, and only while the file is the one the stream closed
	// [DL-R2].
	var resumedHash hash.Hash
	if plan.oneStream() && plan.Have.VerifiedPrefix() == plan.Have.Total() {
		resumedHash = r.hashes.take(rec.ID, partial, plan.Have.VerifiedPrefix(), plan.Validators)
	}

	// Cut the partial back to the highest proven offset, not to the byte the
	// next request starts at. Those were the same number while progress was a
	// prefix and are not the same number now: cutting at the resume point would
	// delete every proven range past the first hole, and a length check could
	// never notice afterwards, because the finished file would still be exactly
	// the right length.
	if err := truncate(partial, plan.Trim); err != nil {
		return 0, "", seen, err
	}

	proven := plan.Have
	// A declared size is the progress total before any byte moves.
	declared := rec.Progress.Total == 0 && spec.Artifact.Size > 0
	if rec.Progress.Done != proven.Total() || declared {
		r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
			rr.Progress.Done = proven.Total()
			if rr.Progress.Total == 0 && spec.Artifact.Size > 0 {
				rr.Progress.Total = spec.Artifact.Size
			}
			return setCheckpoint(rr, Checkpoint{Verified: proven, Validators: plan.Validators})
		})
	}

	// Rebuild the rolling hash over what we are keeping. This is the cost of
	// resuming honestly: a sequential read of what we already have, at disk
	// speed, instead of re-downloading it at network speed.
	//
	// Only for a plan that is one stream to the end, because sha256 is
	// order-dependent: a plan that fills holes writes bytes out of order, and a
	// rolling hash over that order is not the artifact's digest and never will
	// be. That plan hashes the finished file instead, in transfer.
	rolling := plan.oneStream()
	var h hash.Hash = sha256.New()
	if rolling && resumedHash != nil {
		h = resumedHash
	} else if rolling && proven.VerifiedPrefix() > 0 {
		// Local CPU work proportional to the file, with nothing to report to
		// the store. A 40 GB partial re-read at disk speed is minutes and the
		// lease claimed a moment ago lasts thirty seconds, so the first
		// checkpoint after a resume was once refused for a lease that lapsed
		// while this owner sat reading its own file. Hold it on a timer, fed by
		// the read itself.
		hctx, keep := r.keep(ctx, rec.ID, epoch)
		err := readPrefixHash(hctx, partial, proven.VerifiedPrefix(), h, keep.beat)
		if ferr := keep.stop(); ferr != nil {
			return 0, "", seen, ferr
		}
		if err != nil {
			return 0, "", seen, err
		}
	}

	f, err := os.OpenFile(partial, os.O_WRONLY|os.O_CREATE, 0o644)
	if err != nil {
		return 0, "", seen, err
	}
	closed := false
	defer func() {
		if !closed {
			f.Close()
		}
	}()

	// seen follows the transfer: what the source says about the version it is
	// serving, updated as responses arrive and cleared if the stream restarts.
	seen = plan.Validators

	// How far the artifact reaches contiguously from byte zero. Seeded from what
	// is already proven rather than left at nought, because a plan can have no
	// gaps at all: a transfer whose last hole was filled by an owner that died
	// before it could deliver has everything on disk and nothing to ask for.
	total := proven.VerifiedPrefix()
	// The keeper holds the lease while a source is quiet. A source may send
	// nothing for longer than the lease and still be within the silence
	// budget; renewing only from the data path dropped such a transfer after
	// one lease. Every byte the file accepts is a beat.
	fctx, keep := r.keepWatching(ctx, rec.ID, epoch, func(latest *job.Record) {
		if want := latest.Wants(); want != job.WantRun {
			onIntent(want)
		}
	})
	defer keep.stop()
	for _, gap := range plan.Gaps {
		var restarted bool
		total, restarted, err = r.fetch(fctx, rec, spec, epoch, f, h, rolling, gap, &proven, &seen, onIntent, keep.beat)
		if err != nil {
			break
		}
		if restarted {
			// A source answered with a different artifact and the file has been
			// rewritten from byte zero by the stream that just finished. Every
			// remaining gap was a hole in a file that no longer exists.
			break
		}
	}
	// A fenced or stalled owner reports why, in place of the cancellation the
	// keeper caused.
	if fence := keep.stop(); fence != nil {
		err = fence
	}

	// Close before verifying, not after. Windows refuses to delete or rename a
	// file that is still open, so a mismatch discovered while the handle is held
	// would leave the bad partial on disk for the next runner to resume onto.
	if serr := f.Sync(); serr != nil {
		return 0, "", seen, serr // Existing durable checkpoints remain authoritative.
	}
	if cerr := f.Close(); cerr != nil {
		return 0, "", seen, cerr
	}
	closed = true
	if err != nil {
		// A stop or a failure may arrive between byte-driven checkpoints. The
		// full proven range set is written after the sync, including ranges
		// beyond the gap that failed: a prefix written in its place would drop
		// them, and the next plan would trim them off the file [DL-R13, DL-R14].
		_, checkpointErr := r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
			rr.Progress.Done = proven.Total()
			rr.Progress.UpdatedAt = job.At(time.Now())
			return setCheckpoint(rr, Checkpoint{Verified: proven, Validators: seen})
		})
		// The rolling hash over exactly the checkpointed prefix is kept, so
		// this process resumes the stream without reading the prefix again
		// [DL-R2].
		if rolling && checkpointErr == nil && proven.VerifiedPrefix() == proven.Total() {
			r.hashes.keep(rec.ID, partial, h, proven.VerifiedPrefix(), seen)
		} else {
			r.hashes.forget(rec.ID)
		}
		// A requested stop reports a failed checkpoint as its result. A failure
		// keeps its own error, which carries the retry decision.
		if checkpointErr != nil && ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return total, "", seen, checkpointErr
		}
		return total, "", seen, err
	}
	if !rolling {
		// The holes were filled out of order, so the rolling hash is not the
		// artifact's digest. transfer hashes the finished file instead.
		return total, "", seen, nil
	}
	return total, contentdigest.Hex(h.Sum(nil)), seen, nil
}

// acceptedBytes adds the bytes its destination accepted to n, and beats the
// keeper holding the lease for each write that landed any.
type acceptedBytes struct {
	w    io.Writer
	n    *atomic.Int64
	beat func()
	// total is the runner's count of bytes written, for its pool [DL-R58].
	total *atomic.Int64
	// meter is the job's live rate [DL-R59].
	meter *rateMeter
}

// managedWriteLimit bounds an opted-in stream even when its final range is
// open-ended. Restart resets from and the accepted byte count before writing.
type managedWriteLimit struct {
	w         io.Writer
	remaining func() int64
}

func (w managedWriteLimit) Write(p []byte) (int, error) {
	if int64(len(p)) > w.remaining() {
		return 0, ErrOversize
	}
	return w.w.Write(p)
}

// floorStep is how many bytes of an unknown-size download one space check
// admits. It stays below the 64 MiB a download needs before the runtime warns
// about a nearly full disk, so a stream of unknown size checks only the floor.
const floorStep int64 = 16 << 20

// floorWriter asks check for room before each floorStep bytes of a stream
// whose size is unknown, and stops the stream with check's refusal.
type floorWriter struct {
	w       io.Writer
	check   func(string, int64) error
	folder  string
	allowed int64
}

func (w *floorWriter) Write(p []byte) (int, error) {
	if n := int64(len(p)); n > w.allowed {
		step := max(floorStep, n)
		if err := w.check(w.folder, step); err != nil {
			return 0, err
		}
		w.allowed = step
	}
	w.allowed -= int64(len(p))
	return w.w.Write(p)
}

func (c acceptedBytes) Write(p []byte) (int, error) {
	written, err := c.w.Write(p)
	c.n.Add(int64(written))
	if c.total != nil {
		c.total.Add(int64(written))
	}
	c.meter.add(int64(written))
	if written > 0 && c.beat != nil {
		c.beat()
	}
	return written, err
}

// persistOnTimer calls tick with mu held every PersistInterval until stopped.
// A write-driven checkpoint never fires for a source that stalls mid-transfer,
// and a crash during that silence would lose a prefix already on disk.
func (r *Runner) persistOnTimer(mu *sync.Mutex, tick func()) (stop func()) {
	if r.PersistInterval <= 0 {
		return func() {}
	}
	done, finished := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		t := time.NewTicker(r.PersistInterval)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				mu.Lock()
				tick()
				mu.Unlock()
			}
		}
	}()
	return func() {
		close(done)
		<-finished
	}
}

// removeEmptyPartial takes away the working file a transfer opened and never
// wrote to.
//
// DL-R3 forbids deleting a partial to make a record true, and this does not
// break it: a file of no bytes proves no prefix, so nothing is being taken
// away except something the next run would have to explain.
func removeEmptyPartial(partial string) {
	if fi, err := os.Stat(partial); err == nil && fi.Size() == 0 {
		os.Remove(partial)
	}
}

// honour carries out what somebody asked for, once the transfer has stopped.
//
// This is the half of the contract that makes Intent a contract rather than a
// field: the job layer says an owner must converge on what was asked, and this
// is where an owner does it.
func (r *Runner) honour(want job.Want, id string, epoch int64) error {
	switch want {
	case job.WantCancel:
		_, err := r.Store.Update(id, epoch, func(rr *job.Record) error {
			rr.State = job.StateCancelled
			clearFailure(rr)
			clearWaiting(rr)
			return nil
		})
		return err
	case job.WantPause:
		// Nothing to write. Paused means nobody is working on it, and a held
		// lease tells every reader the opposite — including the status line a
		// person is watching to see whether their pause took effect — but the
		// lease is given back by Run's one exit, and releasing here as well made
		// that second release fail with ErrLeaseExpiry against a lease this
		// owner had already handed back.
		//
		// Letting go is safe precisely because Orphans excludes paused jobs, so
		// it does not invite the next sweep to start the job again. Those two
		// decisions only work as a pair.
	}
	return nil
}

// ErrUnportableSink is an absolute sink met by a runner over a shared store.
//
// Not permanent: the record is not wrong, it is wrong HERE. An absolute path is
// valid for the machine whose filesystem it names — the caller that ran `dl -o`
// — and this refusal is a machine's policy about a store several machines can
// write, so the job stays adoptable exactly like ErrForeignPath and ErrUnreachable.
var ErrUnportableSink = errors.New("download: a shared store's record may only name a relative sink")

// refuseUnportableSink stops a runner over a shared store from writing an
// absolute sink chosen by a record another machine wrote. Lexical containment
// already refuses a relative sink that climbs out of the root; this closes the
// half it never covered, where the sink names a filesystem directly and never
// touches the root at all.
func (r *Runner) refuseUnportableSink(s Sink) error {
	if !r.SharedStore || PortableSink(s) {
		return nil
	}
	p := s.Final
	if PortableSink(Sink{Final: p}) {
		p = s.Partial
	}
	return fmt.Errorf("%w: %s", ErrUnportableSink, p)
}

// PortableSink reports whether a sink names a place every machine sharing the
// store can find — a path under the store root — rather than one machine's
// filesystem.
//
// Asked by whoever is about to move the work across a machine boundary: a
// supervisor over a shared store before it adopts, a delegator before it hands
// the job to a box that mounts the store somewhere else. An absolute sink is not
// wrong; it is unanswerable by anyone but the machine that named it.
func PortableSink(s Sink) bool {
	for _, p := range []string{s.Final, s.Partial} {
		if p != "" && !relativeEverywhere(p) {
			return false
		}
	}
	return true
}

func (r *Runner) credentialsForOperation(operationID string) Credentials {
	credentials := r.Credentials
	if bound, ok := credentials.(OperationCredentials); ok {
		credentials = bound.ForOperation(operationID)
	}
	return credentials
}

func (r *Runner) fetch(ctx context.Context, rec *job.Record, spec Spec, epoch int64, f *os.File, h hash.Hash, rolling bool, gap fetchRange, proven *Ranges, seen *Validators, onIntent func(job.Want), beat func()) (int64, bool, error) {
	credentials := r.credentialsForOperation(rec.ID)
	sources := append([]Source(nil), spec.Sources...)
	sort.SliceStable(sources, func(i, j int) bool { return sources[i].Priority < sources[j].Priority })

	from := gap.From
	to := gap.To
	restarted := false

	// fold records what this gap has proven so far. Everything before `at` in
	// this gap is on disk and framed by the transport, which is the same
	// standard the prefix was held to; it is now held per range instead of to
	// one tail.
	fold := func(at int64) (Ranges, error) { return proven.Add(from, at) }

	// restart is the one place the byte stream begins again with the file
	// already open and a rolling hash already part-filled — every other way of
	// starting at zero is settled before either exists, in run.
	//
	// A source has told us the artifact it holds is not the one
	// these bytes came from, so everything derived from those bytes goes: the
	// file back to nothing, the hash back to empty, the recorded prefix and the
	// validators that identified it back to zero. `from` goes with them, so that
	// the offsets this function reports, the checkpoints it writes and any
	// remaining source all agree the transfer now starts at zero.
	//
	// The persistence bookkeeping is reset too. It counts from the offset the
	// attempt began at, and left alone it would hold a number the file no
	// longer reaches — so nothing would be checkpointed until the transfer had
	// re-covered the ground it just threw away.
	// mu guards the persistence bookkeeping, the proven ranges and the
	// validators between the transfer's callbacks and the quiet-transfer timer.
	var mu sync.Mutex
	// onDisk counts bytes the file accepted since `from`. Progress callbacks are
	// throttled, so the quiet-transfer timer checkpoints this count instead.
	var onDisk atomic.Int64
	totalKnown := rec.Progress.Total > 0 || spec.Artifact.Size > 0
	lastPersist := from
	lastPersistAt := time.Now()
	// Zero, so the first checkpoint of the transfer renews. That renewal is
	// this owner's first chance to hear that the lease it claimed is already
	// somebody else's.
	var lastRenew time.Time
	restart := func() error {
		mu.Lock()
		defer mu.Unlock()
		if err := f.Truncate(0); err != nil {
			return err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		h.Reset()
		from = 0
		to = 0
		onDisk.Store(0)
		r.meterOf(rec.ID).restart(0)
		restarted = true
		*proven = nil
		*seen = Validators{}
		lastPersist = 0
		lastPersistAt = time.Now()
		_, err := r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
			rr.Progress.Done = 0
			rr.Progress.UpdatedAt = job.At(time.Now())
			return setCheckpoint(rr, Checkpoint{})
		})
		if err != nil {
			return err
		}
		if check := r.managedSpaceCheck(rec, spec); check != nil {
			return check(filepath.Dir(f.Name()), spec.Artifact.Size)
		}
		return nil
	}

	// A refused renewal means this owner no longer holds the job, and the next
	// one may already be writing to the same file. Nothing below can return an
	// error from inside Fetch's progress callback, so the refusal is kept here
	// and the transfer's own context is cancelled to stop the bytes — the same
	// mechanism the parallel path uses. See TestARefusedRenewalStopsEveryRange.
	var lost error
	fetchCtx, dropped := context.WithCancel(ctx)
	defer dropped()

	var lastErr error
	requires := r.fetcherRequires(rec.Requires)
	for _, src := range sources {
		// Before each open, and so before each resumed range [DL-N3].
		if err := networkAllows(ctx); err != nil {
			return proven.VerifiedPrefix(), restarted, err
		}
		fetcher, ok := r.Fetchers.For(src, requires)
		if !ok {
			lastErr = noFetcherFor(r.Fetchers, src, requires)
			continue
		}
		if err := r.Reach.check(src.Locator); err != nil {
			lastErr = err
			continue
		}
		if _, err := f.Seek(from, io.SeekStart); err != nil {
			return proven.VerifiedPrefix(), restarted, err
		}

		// Resolve the credential now, so the secret exists only for the length
		// of this request and never reaches the record or the Fetcher's source.
		headers, err := headersFor(src, credentials)
		if err != nil {
			lastErr = err
			continue
		}

		// Everything written goes through the hash as well as the file, so the
		// bytes are proven as they land rather than by a second pass later.
		// Except when the bytes are landing out of order — then the hash means
		// nothing and the file is read back at the end instead. See run.
		var w io.Writer = f
		if rolling {
			w = io.MultiWriter(f, h)
		}
		w = acceptedBytes{w: w, n: &onDisk, beat: beat, total: &r.moved, meter: r.meterOf(rec.ID)}
		if r.managedSpaceCheck(rec, spec) != nil {
			w = managedWriteLimit{w: w, remaining: func() int64 { return spec.Artifact.Size - from - onDisk.Load() }}
		}
		if check := r.managedFloorCheck(rec, spec); check != nil {
			w = &floorWriter{w: w, check: check, folder: filepath.Dir(f.Name())}
		}
		mu.Lock()
		lastPersist = from
		lastPersistAt = time.Now()
		onDisk.Store(0)
		mu.Unlock()
		var latestTotal int64
		// report runs with mu held, from the transfer's own progress callback or
		// from the quiet-transfer timer below.
		report := func(written, total int64, quiet bool) {
			at := from + written
			latestTotal = total
			r.meterOf(rec.ID).setTotal(total)
			// Bytes OR time, whichever comes first. The byte threshold
			// keeps a fast link from writing the record constantly; the
			// interval keeps a slow one from never writing it at all. A
			// source that stops sending triggers no callback, so the timer
			// checkpoints what already landed; a crash then keeps that prefix.
			// The first report of a size nobody declared records the total.
			enough := at-lastPersist >= r.PersistEvery
			overdue := r.PersistInterval > 0 && time.Since(lastPersistAt) >= r.PersistInterval
			firstTotal := total > 0 && !totalKnown
			if !enough && !overdue && !quiet && !firstTotal {
				return
			}
			lastPersist = at
			lastPersistAt = time.Now()
			// Durability before the claim: recording "the first N bytes are
			// proven" while N of them are still in a buffer would make a
			// crash resume from bytes that were never written.
			if err := f.Sync(); err != nil {
				return
			}
			next, ferr := fold(at)
			if ferr != nil {
				return
			}
			updated, err := r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
				// Proven bytes, not an offset. The two are the same number
				// for a prefix and only the first means anything once a
				// transfer has holes in it — a sparse file reaches its
				// furthest written byte and says nothing about what is
				// between here and there.
				rr.Progress.Done = next.Total()
				// Only ever fill an unknown size in. A caller that supplied
				// one at submission — modelget resolves it from the registry
				// before any byte moves — has better information than a
				// response header, and a source that lies about its length
				// must not be able to overwrite the number the digest was
				// chosen against.
				if rr.Progress.Total == 0 && total > 0 {
					rr.Progress.Total = total
				}
				rr.Progress.UpdatedAt = job.At(time.Now())
				// The validators go down with the proven bytes, in the same
				// write. A checkpoint that records how far it got but not
				// WHICH version it got that far through is the checkpoint
				// this whole change exists to stop existing.
				return setCheckpoint(rr, Checkpoint{Verified: next, Validators: *seen})
			})
			if err != nil {
				// A checkpoint refused for a stale epoch or a lapsed lease
				// is the store saying this owner no longer holds the work,
				// and it says so one write earlier than the renewal below
				// would. Treating it as advisory is what let a fenced owner
				// go on writing bytes until its next renewal.
				if fencing(err) {
					lost = err
					dropped()
				}
				return
			}
			*proven = next
			if total > 0 {
				totalKnown = true
			}
			// The record was just read and written, so what somebody wants
			// is in hand at no extra cost. Stopping here rather than at the
			// end of the transfer is the difference between a pause button
			// that works and one that takes effect in forty minutes.
			if w := updated.Wants(); w != job.WantRun {
				onIntent(w)
				return
			}
			// Three renewals per TTL, the interval keeper.hold already
			// holds a lease at, rather than one per checkpoint: the
			// checkpoint interval is a property of the link and on a fast
			// one it renewed a thirty-second lease a hundred times in six
			// seconds. Losing the lease is still noticed at every
			// checkpoint, because the Update above is refused for the same
			// two reasons a renewal is. The stream's keeper renews through
			// a quiet source, which reports nothing.
			if time.Since(lastRenew) < renewEvery(r.LeaseTTL) {
				return
			}
			lastRenew = time.Now()
			_, rerr := r.Store.Renew(rec.ID, epoch, r.LeaseTTL)
			if rerr != nil {
				lost = rerr
				dropped()
			}
		}
		// The source is recorded as one that may deliver bytes before it is
		// opened [DL-R54].
		if err := r.marksFor(rec.ID).mark(src); err != nil {
			return proven.VerifiedPrefix(), restarted, err
		}
		stopQuiet := r.persistOnTimer(&mu, func() {
			// Bytes the file accepted are in the kernel; report's Sync makes them
			// durable before the checkpoint claims them.
			if n := onDisk.Load(); from+n > lastPersist {
				report(n, latestTotal, true)
			}
		})
		res, err := fetcher.Fetch(withCredentialHops(fetchCtx, src, credentials, headers), Request{
			Source:     src,
			From:       from,
			To:         to,
			Validators: seen.forSource(sourceKey(src)),
			Out:        w,
			Headers:    headers,
			Reach:      r.Reach,
			Restart:    restart,
			Observed: func(v Validators) {
				mu.Lock()
				defer mu.Unlock()
				if !v.Empty() || v.Weak {
					v.Source = sourceKey(src)
				}
				*seen = v
			},
			Report: func(written, total int64) {
				mu.Lock()
				defer mu.Unlock()
				report(written, total, false)
			},
		})
		stopQuiet()
		// Whatever landed is proven to the same standard the prefix was held to,
		// so fold it in before answering — success or failure. On failure that
		// is the difference between a stop that keeps its bytes and one that
		// throws them away, and it is why the record is written here rather
		// than only on the periodic callback.
		if got, ferr := fold(from + res.Written); ferr == nil {
			*proven = got
		}

		// Ahead of every other reading of err, because err here is the
		// cancellation this owner asked for and reporting that would hide why.
		if lost != nil {
			return proven.VerifiedPrefix(), restarted, lost
		}
		if err == nil {
			return proven.VerifiedPrefix(), restarted, nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			// Cancellation is not a source failure; do not burn the other
			// sources on it.
			return proven.VerifiedPrefix(), restarted, err
		}
		this := fmt.Errorf("source %s: %w", src.Scheme, err)

		// A failed source may still have contributed bytes. Stop rather than
		// letting the next source write over a hole this one left mid-write.
		if res.Written > 0 {
			return proven.VerifiedPrefix(), restarted, this
		}
		// A source that says no does not speak for a mirror that merely dropped
		// the connection. Only the answer that comes back decides whether the
		// job is over, so a retryable failure anywhere in the list outranks a
		// refusal that happened to come last.
		if lastErr == nil || Permanent(lastErr) || !Permanent(this) {
			lastErr = this
		}
	}
	if lastErr == nil {
		lastErr = ErrNoFetcher
	}
	return proven.VerifiedPrefix(), restarted, lastErr
}

// How long a job that recorded a failure is left alone before anybody tries it
// again, and the ceiling that wait grows to.
const (
	RetryDelay = 15 * time.Second
	RetryMax   = 15 * time.Minute
)

// DefaultLifetime is how long after its creation a job keeps being retried
// when the runner sets no Lifetime.
const DefaultLifetime = 7 * 24 * time.Hour

// endRetries returns err marked terminal, with the time spent retrying in its
// words, when the next attempt of rec would begin after the retry end: the
// earlier of ctx's deadline and the job's creation plus its lifetime.
// Otherwise it returns err unchanged.
func (r *Runner) endRetries(ctx context.Context, rec *job.Record, err error) error {
	lifetime := r.Lifetime
	if lifetime <= 0 {
		lifetime = DefaultLifetime
	}
	end := rec.CreatedAt.Time.Add(lifetime)
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(end) {
		end = deadline
	}
	now := time.Now()
	failed := *rec
	failed.UpdatedAt = job.At(now)
	failed.Error = err.Error()
	if !RetryAfter(&failed).After(end) {
		return err
	}
	return Terminal(fmt.Errorf("download: gave up after %s of retries: %w", now.Sub(rec.CreatedAt.Time).Round(time.Second), err))
}

// RetryAfter is the earliest a job that failed may be picked up again.
//
// The attempt count is the lease epoch. It rises by one every time an owner
// claims the job, it is already in the record in all three languages, and it
// costs nothing to read — so backing off needs no new field and no change to a
// contract three implementations have to agree on forever.
//
// Only a job that recorded a failure waits. An owner that was killed never got
// to write one, so the crash-and-resume case — the case this project exists for
// — is adopted as fast as it always was.
//
// The wait is fully jittered [DL-R49]: uniform between RetryFloor and JOB-B2's
// bound for this attempt, so jobs that failed together do not all come back
// together. The draw is seeded by the record's id and epoch, so every sweep
// reads the same time for the same attempt.
func RetryAfter(rec *job.Record) time.Time {
	if LastFailure(rec) == nil {
		return time.Time{}
	}
	bound := RetryDelay
	for i := int64(1); i < rec.Lease.Epoch && bound < RetryMax; i++ {
		bound *= 2
	}
	if bound > RetryMax {
		bound = RetryMax
	}
	return rec.UpdatedAt.Time.Add(jittered(rec.ID, rec.Lease.Epoch, bound))
}

// RetryFloor is the shortest retry backoff a jittered draw gives.
const RetryFloor = 5 * time.Second

// jittered draws a wait uniform in [RetryFloor, bound] from id and epoch.
func jittered(id string, epoch int64, bound time.Duration) time.Duration {
	if bound <= RetryFloor {
		return bound
	}
	h := fnv.New64a()
	h.Write([]byte(id))
	var e [8]byte
	for i := range e {
		e[i] = byte(epoch >> (8 * i))
	}
	h.Write(e[:])
	span := uint64(bound - RetryFloor)
	return RetryFloor + time.Duration(h.Sum64()%(span+1))
}

// readable splits what a sweep answered from what it could not read.
//
// job.List and job.Orphans return *job.ErrUnreadable ALONGSIDE their records,
// never instead of them, so a store holding one corrupt file is a store a sweep
// must still work with. Treating that as a failed call denies service to every
// job that decoded because of one that did not; dropping it lets a half-blind
// sweep report itself healthy. So the records come back and the refusal travels
// beside them, for the caller to carry out with its own answer.
func readable(recs []*job.Record, err error) (kept []*job.Record, unread, fatal error) {
	var u *job.ErrUnreadable
	if err != nil && !errors.As(err, &u) {
		return nil, nil, err
	}
	return recs, err, nil
}

// adoptOne runs one adopted job and reports whether it counts as adopted.
func (r *Runner) adoptOne(ctx context.Context, id string) (bool, error) {
	err := r.Run(ctx, id)
	switch {
	case errors.Is(err, ErrWaiting):
		return false, nil
	case err == nil:
		r.Classes.forget(id)
		r.Raises.settle(id)
		r.raisedRecords.Delete(id)
		r.apps.Delete(id)
		if r.DeliverEach {
			if rec, err := r.Store.Load(id); err == nil {
				r.deliverPresent(rec)
			}
		}
		return true, nil
	default:
		// One bad job must not stop the rest being rescued -- and must not
		// disappear either. A bare `continue` here meant a job that failed
		// every single sweep was indistinguishable from one nobody needed
		// to touch.
		return false, fmt.Errorf("%s: %w", id, err)
	}
}

// hashFile reads a whole file and returns its size and digest. Used after a
// delegate reports success, because delegates do not check content: BITS
// verifies size and timestamp only, and says so in its own documentation.
//
// It reports as it goes, and that is not decoration. Verifying a delivered file
// is the longest phase of a delegated download after the transfer itself, it is
// local CPU with no network progress to ride, and on a multi-gigabyte model it
// legitimately runs for minutes. Something has to say that it is advancing, or
// the only two parties who care — the person watching a progress bar, and the
// owner's own watchdog — both read it as nothing happening.
//
// report may be nil. ctx stops it between chunks, which is what makes a fenced
// owner stop hashing a file it may no longer act on.
func hashFile(ctx context.Context, path string, report func(done, total int64)) (int64, string, error) {
	return contentdigest.File(ctx, path, report)
}

// copyReporting is io.Copy that says how it is getting on and can be stopped.
//
// A megabyte per chunk. io.Copy's own 32 KiB would call back forty thousand
// times for every gigabyte, and the callers here are feeding a watchdog and a
// progress bar rather than counting bytes — 40,000 calls for a 40 GB file is
// enough for both and cheap for neither party to ignore.
func copyReporting(ctx context.Context, dst io.Writer, src io.Reader, total int64, report func(done, total int64)) (int64, error) {
	buf := make([]byte, 1<<20)
	var done int64
	for {
		if err := ctx.Err(); err != nil {
			return done, err
		}
		n, rerr := src.Read(buf)
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return done, werr
			}
			done += int64(n)
			if report != nil {
				report(done, total)
			}
		}
		if rerr == io.EOF {
			return done, nil
		}
		if rerr != nil {
			return done, rerr
		}
	}
}

func truncate(path string, size int64) error {
	st, err := os.Stat(path)
	if os.IsNotExist(err) {
		if size == 0 {
			return nil
		}
		return fmt.Errorf("download: cannot resume from %d, %s does not exist", size, path)
	}
	// A file already that long is left untouched, so its modification time
	// still identifies it.
	if err == nil && st.Size() == size {
		return nil
	}
	return os.Truncate(path, size)
}

// readPrefixHash is hashPrefix; a test counts its calls.
var readPrefixHash = hashPrefix

// hashPrefix rebuilds the rolling hash over bytes an earlier owner proved.
//
// beat is called per chunk and writes nothing. That is the distinction the
// keeper exists to draw: whether the work is moving is an in-process question
// answered thousands of times a second for free, and whether the record should
// say so is a separate one answered every few seconds at the cost of a file
// write. Conflating them is what put lease renewal on the data path.
func hashPrefix(ctx context.Context, path string, n int64, h hash.Hash, beat func()) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	copied, err := copyReporting(ctx, h, io.LimitReader(f, n), n, func(int64, int64) {
		if beat != nil {
			beat()
		}
	})
	if err != nil {
		return err
	}
	if copied < n {
		// The same answer io.CopyN gave: the prefix is shorter than the
		// checkpoint claimed, and resuming onto it would be resuming onto bytes
		// that are not there.
		return io.EOF
	}
	return nil
}

// renameFile is os.Rename; a test replaces it to stand in for a rename across
// volumes.
var renameFile = os.Rename

// deliver moves the proven bytes into place. Rename is atomic within a volume;
// across volumes it is not available at all, so fall back to a reflink where the
// filesystem shares blocks, and to a copy elsewhere. Lemonade's downloader
// copies too.
//
// The copy goes to a new file in the destination's folder and is renamed over
// the destination. Opening the destination itself would write through a
// symbolic link, junction or hard link found there, into a file outside it.
func deliver(ctx context.Context, partial, final string) error {
	return deliverReporting(ctx, partial, final, 0, nil, nil, nil)
}

// deliveryCopy is copyReporting; a test slows it down.
var deliveryCopy = copyReporting

// deliverReporting is deliver with a space check, whose copy across volumes stops
// with ctx and calls beat for every megabyte it writes.
func deliverReporting(ctx context.Context, partial, final string, total int64, check func(string, int64) error, checkSink func() (bool, error), beat func()) error {
	if err := prepareDeliveryFolder(final, checkSink); err != nil {
		return err
	}
	if err := renameFile(partial, final); err == nil {
		return nil
	}
	// Two mounts of one btrfs, or a rename Windows refused on one ReFS
	// volume, still share blocks: a reflink takes no new space.
	if staged, err := cloneBeside(partial, final); err == nil {
		if attempted, err := renameDelivery(staged, final, checkSink); err != nil {
			if attempted {
				os.Remove(staged)
			}
			return err
		}
		return os.Remove(partial)
	}
	if check != nil {
		if err := check(filepath.Dir(final), total); err != nil {
			return err
		}
	}
	in, err := os.Open(partial)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.CreateTemp(filepath.Dir(final), "."+filepath.Base(final)+".*.delivering")
	if err != nil {
		return err
	}
	staged := out.Name()
	// CreateTemp makes the file private; a delivered file has the partial's mode.
	if err := out.Chmod(0o644); err != nil {
		out.Close()
		os.Remove(staged)
		return err
	}
	if _, err := deliveryCopy(ctx, out, in, total, func(int64, int64) {
		if beat != nil {
			beat()
		}
	}); err != nil {
		out.Close()
		os.Remove(staged)
		return err
	}
	if err := out.Sync(); err != nil {
		out.Close()
		os.Remove(staged)
		return err
	}
	if err := out.Close(); err != nil {
		os.Remove(staged)
		return err
	}
	if attempted, err := renameDelivery(staged, final, checkSink); err != nil {
		if attempted {
			os.Remove(staged)
		}
		return err
	}
	in.Close()
	return os.Remove(partial)
}

func prepareDeliveryFolder(final string, checkSink func() (bool, error)) error {
	if checkSink != nil {
		if checked, err := checkSink(); err != nil || checked {
			return err
		}
	}
	return os.MkdirAll(filepath.Dir(final), 0o755)
}

func renameDelivery(staged, final string, checkSink func() (bool, error)) (bool, error) {
	if checkSink != nil {
		if _, err := checkSink(); err != nil {
			// Folder custody is uncertain. Keep the staged name as well as
			// the partial, and do not operate on either pathname again.
			return false, err
		}
	}
	return true, os.Rename(staged, final)
}

// TakeDelivery is the requester saying "I have it".
//
// StateTransferred means the bytes are here and proven and nobody has claimed
// them yet. That second half existed in the design from the start — BITS forces
// it, and the survey found the same shape everywhere the worker and the consumer
// are different processes — but nothing in this layer ever performed it. So
// finished jobs accumulated in the store forever, `dl watch` listed downloads
// that had completed days earlier, and the state that was supposed to mean
// "waiting for you" meant "waiting for nobody".
//
// It is idempotent and it is not an error to call on a job somebody else has
// already acknowledged: taking delivery twice is the same as taking it once.
func (r *Runner) TakeDelivery(id string) error {
	rec, err := r.Store.Load(id)
	if err != nil {
		return err
	}
	if rec.State == job.StateComplete {
		return nil
	}
	if rec.State != job.StateTransferred {
		return fmt.Errorf("download: %s is %s, not %s", id, rec.State, job.StateTransferred)
	}
	claimed, err := r.Store.Claim(id, r.Owner, r.LeaseTTL)
	if err != nil {
		// Somebody else is mid-delivery. The bytes are still there and still
		// proven, so this is not a failure of ours.
		return nil
	}
	epoch := claimed.Lease.Epoch
	// No release afterwards. COMPLETE is terminal, so the store refuses every
	// write from this epoch including the one that would hand the lease back —
	// and there is nothing to hand it back to, because nothing may claim a
	// finished job either. The lease lapses on its own.
	_, err = r.Store.Update(id, epoch, func(rr *job.Record) error {
		rr.State = job.StateComplete
		return nil
	})
	return err
}

// TakeDeliveryAll closes out finished work whose bytes are demonstrably present.
//
// # Why this has to exist
//
// TRANSFERRED means the bytes arrived and were proven, and COMPLETE means
// somebody said "I have them". The two-phase ending is not bureaucracy: it is
// the only way to express "the service finished this while your application was
// closed", and BITS enforces the same shape by refusing to release a file until
// Complete is called.
//
// But nothing was performing the second half. Every other state survives its
// owner dying, because the lease lapses and a supervisor adopts the job.
// TRANSFERRED is deliberately excluded from that sweep — adopting it would
// re-download a finished file, which once cost a NAS 313 MB on a loop — and the
// exclusion that prevents the loop is the same one that strands the record.
//
// The result was visible in a real download manager: three rows sitting at 100%
// labelled "paused", for files that were complete on disk. A person seeing that
// reasonably clicks resume, and resume does nothing, because there is nothing
// left to fetch.
//
// # What it will and will not close
//
// Only jobs whose destination is actually there, at the size that was proven.
// A transferred job whose file is MISSING is a real pending transition — the
// bytes may be on a NAS and still have to cross — and that is the one case a
// person should ever see, because it is the only one where something still has
// to happen.
//
// It does not re-hash. The digest was checked when those bytes were proven, and
// rehashing gigabytes on every sweep would spend real time re-answering a
// question already answered.
func (r *Runner) TakeDeliveryAll(ctx context.Context) (int, error) {
	all, unread, err := readable(r.Store.List())
	if err != nil {
		return 0, err
	}
	n := 0
	for _, rec := range all {
		if r.deliverPresent(rec) {
			n++
		}
	}
	return n, unread
}

// deliveryPath is the local destination a TRANSFERRED job may take delivery
// from. A malformed record or a refused sink has no pending delivery here.
func (r *Runner) deliveryPath(rec *job.Record) (string, bool) {
	if rec.Kind != Kind || rec.State != job.StateTransferred {
		return "", false
	}
	spec, err := SpecOf(rec)
	if err != nil {
		return "", false
	}
	_, final, err := LocalSink(r.Store, rec.ID, spec.Sink)
	if err != nil {
		return "", false
	}
	return final, r.refuseUnportableSink(spec.Sink) == nil
}

// deliverPresent takes delivery of one TRANSFERRED download whose bytes are
// demonstrably present, and reports whether it did. See TakeDeliveryAll.
func (r *Runner) deliverPresent(rec *job.Record) bool {
	final, _ := r.deliveryPath(rec)
	if final == "" {
		return false
	}
	st, err := os.Stat(final)
	switch {
	case err == nil && !st.IsDir():
		// The bytes are where they were asked to go. Size is the cheap half
		// of the proof and the half that catches a truncated or replaced
		// file; zero total means the source never said, in which case the
		// file being present is all there is to go on.
		if want := rec.Progress.Total; want > 0 && st.Size() != want {
			return false
		}

	case rec.Delegated() && !rec.Delegation.Delivered:
		// A delegate still holds these bytes and they have yet to cross.
		// That is a real pending transition and the one case a person
		// should see, because something still has to happen.
		return false

	default:
		// Delivered, and since moved or consumed by whoever wanted it.
		//
		// TRANSFERRED is only ever set AFTER the bytes reach their final
		// path — the in-process runner delivers before marking it, and the
		// delegated path finalises first. So a missing file here does not
		// mean the delivery failed; it means it succeeded and something
		// then used the result. Lemonade downloads a backend zip to %TEMP%,
		// extracts it, and deletes the zip: correct behaviour that left a
		// record no file-existence test could ever satisfy, sitting in a
		// download manager as a finished-looking row labelled "paused",
		// forever.
		//
		// Requiring the file to still be there confused "did this arrive"
		// with "is it still where it landed", and only the first is this
		// layer's business.
	}
	return r.TakeDelivery(rec.ID) == nil
}

// SharedStoreRoot reports whether a store root is written by machines other than
// this one, from the only evidence a program has without being told: a UNC root
// names somebody else's machine.
//
// Not a complete answer, and it does not try to be. A mapped drive letter and an
// NFS mount point are shares that look local, and a supervisor over one of those
// is told so — see ABSTRACTION_SHARED_STORE in cmd/jobd. What this closes is the
// case where the evidence is in the path itself.
//
// Both separators are read on every platform, deliberately, and filepath is the
// wrong package here: a store root is data that travels, so a supervisor on
// Linux reads roots written by Windows. filepath.ToSlash is the identity
// function off Windows, which made `\\nas\share` local there and shared here —
// one root, two machines, two answers.
func SharedStoreRoot(root string) bool {
	return len(root) >= 2 && pathSeparator(root[0]) && pathSeparator(root[1])
}

func pathSeparator(c byte) bool { return c == '/' || c == '\\' }

// ordersSources reports whether OA orders job id's sources [DL-R56].
func (r *Runner) ordersSources(id string) bool {
	return r.OrdersSources != nil && r.OrdersSources(id)
}
