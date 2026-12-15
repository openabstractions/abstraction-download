package download

import (
	"context"
	"os"
	"strings"
	"sync"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// DownloadArchive is a folder of earlier downloads a runner checks before the
// sources of a job that names its SHA-256, and keeps a copy of what the
// sources delivered in [DL-R44]. The archive package implements it over
// the download archive the person sets in the Panel.
type DownloadArchive interface {
	// Fill writes the archived file whose digest is digest into partial,
	// hashing every byte, and reports the bytes written and whether partial
	// now holds exactly that file. size is zero when unknown. A missing,
	// asleep or differing archive answers false within ctx; partial is
	// then removed or left as it was.
	Fill(ctx context.Context, digest string, size int64, partial string, progress func(done, total int64)) (int64, bool)
	// Keep offers a delivered, verified file of the job operation for the
	// archive. It must return at once; the copy runs in the background.
	Keep(operation, final, digest string)
}

// ModelMemberArchive copies a delivered confirmed model member into the
// archive at any size. An automatic member, one a model set pins, follows
// Keep a copy of new downloads; an accepted offer member is the person's
// explicit choice and is always kept.
type ModelMemberArchive interface {
	KeepModelMember(operation, final, digest string, bounds []Bound, automatic bool)
	// HasModelMember reports whether the archive holds digest or a queued
	// copy of it. An unreadable archive setting answers false.
	HasModelMember(digest string) bool
}

// RecoverModelKeeps queues the archive copy of every delivered confirmed
// model member whose copy and queued record are both missing. A runtime
// stopped between delivery and its archive record finishes the keep at its
// next start. It answers the number of members queued again.
func (r *Runner) RecoverModelKeeps(ctx context.Context) int {
	members, ok := r.Archive.(ModelMemberArchive)
	if !ok || r.ClassifyModelMember == nil {
		return 0
	}
	all, _, err := readable(r.Store.List())
	if err != nil {
		return 0
	}
	n := 0
	for _, rec := range all {
		if ctx.Err() != nil {
			return n
		}
		if rec.Kind != Kind || rec.Delegated() || rec.State != job.StateTransferred && rec.State != job.StateComplete {
			continue
		}
		spec, err := SpecOf(rec)
		if err != nil || !strings.HasPrefix(spec.Artifact.Digest, "sha256:") || members.HasModelMember(spec.Artifact.Digest) {
			continue
		}
		_, final, err := LocalSink(r.Store, rec.ID, spec.Sink)
		if err != nil {
			continue
		}
		info, err := os.Stat(final)
		if err != nil || !info.Mode().IsRegular() || spec.Artifact.Size > 0 && info.Size() != spec.Artifact.Size {
			continue
		}
		member, err := r.modelArchiveMember(ctx, rec.ID, Artifact{Digest: spec.Artifact.Digest, Size: info.Size()})
		if err != nil || member == ModelArchiveUnconfirmed {
			continue
		}
		bounds, ok := recordBounds(rec, spec)
		if !ok {
			continue
		}
		members.KeepModelMember(rec.ID, final, spec.Artifact.Digest, r.stampAccount(rec.ID, spec.Artifact.Digest, bounds), member == ModelArchivePinned)
		n++
	}
	if n > 0 && r.Logf != nil {
		r.Logf("download archive: queued %d delivered model members again at start", n)
	}
	return n
}

// ResumableArchive is a BoundedArchive that keeps what it copied after a
// copy stops, for the job's sources to continue, and continues bytes the
// job already proved [DL-R57]. opening is told each entry's bounds before its
// first byte is copied, and an entry it refuses is not copied. The bounds
// returned are those of every entry that copied into partial.
type ResumableArchive interface {
	BoundedArchive
	FillResume(ctx context.Context, digest string, size int64, partial string, allow func([]Bound) bool, opening func([]Bound) error, progress func(done, total int64)) (int64, bool, []Bound)
}

// fromArchive fills partial from the runner's archive when the job names a
// SHA-256 [DL-R44]. The lease is renewed and progress recorded while the
// archive copies. filled is false when the archive does not hold the file;
// the job then goes to its sources.
//
// A ResumableArchive also continues a job whose proven bytes are one prefix,
// and its copy is checkpointed every PersistInterval as a stream is. Bytes it
// leaves behind when the copy stops are checkpointed as the job's proven
// prefix, and kept reports them: the sources continue from there, and the
// digest over the whole file decides [DL-R57]. OA's own job skips the archive
// when the archive's measured rate is clearly below its fastest source's
// [DL-R56]. A confirmed model member always checks the archive first
// [DL-R61].
func (r *Runner) fromArchive(ctx context.Context, rec *job.Record, spec Spec, epoch int64, partial string) (total int64, filled, kept bool, err error) {
	if r.Archive == nil || !strings.HasPrefix(spec.Artifact.Digest, "sha256:") || r.boxOwned(rec.ID) {
		return 0, false, false, nil
	}
	if r.ordersSources(rec.ID) && archiveSlowerThanSources(spec) {
		member, err := r.modelArchiveMember(ctx, rec.ID, spec.Artifact)
		if err != nil || member == ModelArchiveUnconfirmed {
			return 0, false, false, err
		}
	}
	cp, err := CheckpointOf(rec)
	if err != nil {
		return 0, false, false, nil
	}
	have, err := cp.Proven()
	if err != nil {
		return 0, false, false, nil
	}
	resumable, canResume := r.Archive.(ResumableArchive)
	prefix := have.VerifiedPrefix()
	if have.Total() > 0 && (!canResume || !prefixShaped(have)) {
		return 0, false, false, nil
	}
	if prefix > 0 || canResume {
		// Bytes past the proven prefix were written by an owner that
		// stopped before checkpointing them; the archive copy continues
		// from what is proven [DL-R1, DL-R2].
		if err := truncateIfLonger(partial, prefix); err != nil {
			return 0, false, false, nil
		}
	}
	kctx, keep := r.keep(ctx, rec.ID, epoch)
	// mu guards what the copy reported and what the checkpoint holds.
	var mu sync.Mutex
	var last time.Time
	var shown bool
	reported, checkpointed := prefix, prefix
	meter := &archiveMeter{start: sourceRecords.now(), base: prefix, last: prefix}
	rate := r.meterOf(rec.ID)
	progress := func(done, size int64) {
		keep.beat()
		meter.progress(done)
		mu.Lock()
		if done > reported {
			r.moved.Add(done - reported)
			rate.add(done - reported)
		}
		reported = done
		due := time.Since(last) >= time.Second
		if due {
			last = time.Now()
			shown = true
		}
		mu.Unlock()
		if !due {
			return
		}
		_, err := r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
			rr.Progress.Done = done
			if rr.Progress.Total == 0 {
				rr.Progress.Total = size
			}
			rr.Progress.UpdatedAt = job.At(time.Now())
			return nil
		})
		keep.refused(err)
	}
	// What the copy wrote is checkpointed every PersistInterval, on time
	// alone, as a stream's bytes are: a crash loses at most one interval of
	// them [DL-R39, DL-R57]. Durability comes before the claim.
	stopCheckpoints := func() {}
	if canResume {
		stopCheckpoints = r.persistOnTimer(&mu, func() {
			if reported == checkpointed || syncPath(partial) != nil {
				return
			}
			at := reported
			_, err := r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
				rr.Progress.Done = at
				rr.Progress.UpdatedAt = job.At(time.Now())
				return setCheckpoint(rr, Checkpoint{Verified: prefixRanges(at), Validators: cp.Validators})
			})
			keep.refused(err)
			if err == nil {
				checkpointed, shown = at, true
			}
		})
	}
	// An archive that keeps provenance fills only from an entry whose bounds
	// this job meets, and the bytes carry those bounds [DL-R54]. A
	// credential bound there names the account that fetched the bytes, and
	// rule 1 never applies to archive entries.
	allow := func(b []Bound) bool { return r.meetsAll(rec.ID, spec, b, "", false) }
	switch archive := r.Archive.(type) {
	case ResumableArchive:
		marks := r.marksFor(rec.ID)
		var bounds []Bound
		total, filled, bounds = resumable.FillResume(kctx, spec.Artifact.Digest, spec.Artifact.Size, partial, allow, marks.inheritNow, progress)
		marks.inherit(bounds)
	case BoundedArchive:
		var bounds []Bound
		total, filled, bounds = archive.FillBounded(kctx, spec.Artifact.Digest, spec.Artifact.Size, partial, allow, progress)
		if filled {
			r.marksFor(rec.ID).inherit(bounds)
		}
	default:
		total, filled = r.Archive.Fill(kctx, spec.Artifact.Digest, spec.Artifact.Size, partial, progress)
	}
	stopCheckpoints()
	meter.finish()
	if fence := keep.stop(); fence != nil {
		return 0, false, false, fence
	}
	if filled {
		return total, true, false, nil
	}
	if canResume {
		// What the copy left is the job's proven prefix: the file is the
		// floor, and the next source continues from its end [DL-R57].
		held := int64(0)
		if syncPath(partial) == nil {
			if st, serr := os.Stat(partial); serr == nil {
				held = st.Size()
			}
		}
		removeEmptyPartial(partial)
		if held != prefix || shown {
			latest, err := r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
				rr.Progress.Done = held
				rr.Progress.UpdatedAt = job.At(time.Now())
				return setCheckpoint(rr, Checkpoint{Verified: prefixRanges(held), Validators: cp.Validators})
			})
			if err != nil {
				return 0, false, false, err
			}
			*rec = *latest
		}
		return 0, false, held > 0, nil
	}
	if shown {
		// The archive copy's progress is no checkpoint: the sources start
		// from zero.
		//unchecked: a refused reset leaves the shown progress for the next checkpoint to replace.
		_, _ = r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
			rr.Progress.Done = 0
			rr.Progress.UpdatedAt = job.At(time.Now())
			return nil
		})
	}
	return 0, false, false, nil
}

// prefixRanges is the range set [0, n), or none.
func prefixRanges(n int64) Ranges {
	if n <= 0 {
		return nil
	}
	rs, _ := Ranges(nil).Add(0, n)
	return rs
}

// syncPath flushes path's bytes to disk through a handle of its own.
func syncPath(path string) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	serr := f.Sync()
	if cerr := f.Close(); serr == nil {
		serr = cerr
	}
	return serr
}

// truncateIfLonger cuts path to n bytes when it holds more. A missing file
// is nothing to cut.
func truncateIfLonger(path string, n int64) error {
	st, err := os.Stat(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if st.Size() > n {
		return os.Truncate(path, n)
	}
	return nil
}
