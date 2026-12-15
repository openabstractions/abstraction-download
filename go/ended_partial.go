package download

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// adoptEndedPartial continues proven bytes left by an earlier failed or
// cancelled download of the same artifact when this job has proven nothing of
// its own yet. The bytes stay in the job store's work folder; the earlier
// record keeps its own name and this job gets a link to them.
func (r *Runner) adoptEndedPartial(ctx context.Context, rec *job.Record, spec Spec, epoch int64, partial string) error {
	if handled, err := r.adoptRestarted(ctx, rec, spec, epoch, partial); handled {
		return err
	}
	if spec.Artifact.Digest == "" || spec.ArchiveOnly || !managedSink(rec, spec) {
		return nil
	}
	cp, err := CheckpointOf(rec)
	if err != nil {
		return err
	}
	have, err := cp.Proven()
	if err != nil || len(have) > 0 || rec.Progress.Done > 0 {
		return nil
	}
	all, _, err := readable(r.Store.List())
	if err != nil || len(all) == 0 {
		return nil
	}
	var (
		best          *job.Record
		bestPartial   string
		bestRanges    job.Ranges
		bestAvailable int64
	)
	for _, old := range all {
		if old == nil || old.ID == rec.ID || old.Kind != Kind {
			continue
		}
		if old.State != job.StateFailed && old.State != job.StateCancelled {
			continue
		}
		oldSpec, err := SpecOf(old)
		if err != nil || !managedSink(old, oldSpec) || !sameDigest(oldSpec.Artifact.Digest, spec.Artifact.Digest) || oldSpec.Artifact.Size != spec.Artifact.Size {
			continue
		}
		oldPartial, _, err := LocalSink(r.Store, old.ID, oldSpec.Sink)
		if err != nil {
			continue
		}
		ranges, err := resumable(old, oldPartial)
		if err != nil || len(ranges) == 0 {
			continue
		}
		if total := ranges.Total(); best == nil || total > bestAvailable {
			best, bestPartial, bestRanges, bestAvailable = old, oldPartial, ranges, total
		}
	}
	if best == nil || ctx.Err() != nil {
		return ctx.Err()
	}
	if err := linkPartial(bestPartial, partial); err != nil {
		return nil
	}
	_, err = r.Store.Update(rec.ID, epoch, func(rr *job.Record) error {
		rr.Progress.Done = bestRanges.Total()
		rr.Progress.Total = spec.Artifact.Size
		rr.Progress.UpdatedAt = job.At(time.Now())
		return setCheckpoint(rr, Checkpoint{Verified: bestRanges})
	})
	if err != nil {
		return err
	}
	updated, err := r.Store.Load(rec.ID)
	if err != nil {
		return err
	}
	*rec = *updated
	return nil
}

// linkPartial gives dst the bytes src already holds without copying when the
// volume supports links, and copies them otherwise.
func linkPartial(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	info, err := os.Lstat(src)
	if err != nil || !info.Mode().IsRegular() {
		if err != nil {
			return err
		}
		return os.ErrInvalid
	}
	_ = os.Remove(dst)
	if err := os.Link(src, dst); err == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	if err := out.Close(); copyErr == nil {
		copyErr = err
	}
	if copyErr != nil {
		_ = os.Remove(dst)
	}
	return copyErr
}
