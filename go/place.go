package download

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/openabstractions/abstraction-identity/fileid"
	job "github.com/openabstractions/abstraction-job/go"
	contentdigest "github.com/openabstractions/abstraction-storage/go/digest"
)

// Placement puts bytes already on this machine into a destination by the
// cheapest means the filesystem offers [DL-QUEUE-CONTROLS, ruling of
// 2026-11-22 for stage D2]:
//
//   - a reflink, when source and destination share a volume whose filesystem
//     shares blocks between files: ReFS and Dev Drive block cloning, APFS
//     clonefile, Linux FICLONE on btrfs and XFS. The destination is its own
//     file, and a write to it never reaches the source;
//   - a copy everywhere else.
//
// A hardlink is for a destination declared read-only. No request can declare
// one yet, so placement never hardlinks: every placed destination is a file
// of its own, and writing it never writes the proven copy it came from. A
// hardlinked destination shares the stored blob's read-only mark; removing it
// goes through abstraction-storage layout.Unlink, which keeps that mark.

// errNoClone says this filesystem shares no blocks between these two files.
// The caller copies instead.
var errNoClone = errors.New("download: this filesystem cannot share blocks between these files")

func storeHint(src Source) (string, bool) {
	store, marked := src.Attrs["store"]
	return store, src.Scheme == "file" && marked
}

// Reuse hints only take the complete-file path. The recorded source indices
// still refer to the unfiltered spec, and caller-supplied transfer sources keep
// their relative order. Old job hints are rediscovered through provenFor.
func reuseSources(sources []Source) (regular, hints []Source) {
	for _, src := range sources {
		switch store, hint := storeHint(src); {
		case !hint:
			regular = append(regular, src)
		case store != "job":
			hints = append(hints, src)
		}
	}
	return regular, hints
}

// cloneInto makes dst a reflink of src. dst must not exist. A failure leaves
// no dst behind.
func cloneInto(src, dst string) error {
	st, err := os.Lstat(src)
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() {
		return errNoClone
	}
	return cloneFile(src, dst, st.Size())
}

// cloneBeside makes a reflink of src in final's folder, under a name no other
// file holds, for delivery to rename over final.
func cloneBeside(src, final string) (string, error) {
	held, err := os.CreateTemp(filepath.Dir(final), "."+filepath.Base(final)+".*.delivering")
	if err != nil {
		return "", err
	}
	staged := held.Name()
	held.Close()
	if err := os.Remove(staged); err != nil {
		return "", err
	}
	if err := cloneInto(src, staged); err != nil {
		return "", err
	}
	return staged, nil
}

// placeProven returns a verified, attempt-owned snapshot. The partial and
// its checkpoint stay available to a transfer if no usable snapshot exists.
func (r *Runner) placeProven(ctx context.Context, rec *job.Record, spec Spec, epoch int64, partial string, sources []Source) (*reuseFile, error) {
	if len(sources) == 0 || spec.Artifact.Digest == "" {
		return nil, nil
	}
	if st, err := os.Lstat(partial); err == nil && !st.Mode().IsRegular() {
		return nil, nil
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	stagePath := reuseStage(partial, rec.ID, epoch)
	requires := r.fetcherRequires(rec.Requires)
	check := r.managedSpaceCheck(rec, spec)
	if check == nil {
		check = r.managedFloorCheck(rec, spec)
	}
	for _, src := range sources {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := networkAllows(ctx); err != nil {
			return nil, err
		}
		store, hint := storeHint(src)
		if src.Scheme != "file" || (!src.proven && (!hint || store == "job")) {
			continue
		}
		fetcher, ok := r.Fetchers.For(src, requires)
		if !ok {
			continue
		}
		if !src.proven {
			// Runtime file authority belongs to ProvenFile and the checked
			// store discovery. Library File can read its own hints.
			switch fetcher.(type) {
			case File, *File:
			default:
				continue
			}
		}
		if err := r.Reach.check(src.Locator); err != nil {
			continue
		}
		if err := r.marksFor(rec.ID).mark(src); err != nil {
			return nil, err
		}
		hctx, keep := r.keep(ctx, rec.ID, epoch)
		stage, cloned, err := snapshotStoreFile(hctx, src.Locator, stagePath, spec.Artifact.Size, check, keep.beat)
		if err == nil {
			err = stage.verify(hctx, spec.Artifact.Digest, keep.beat)
		}
		if fence := keep.stop(); fence != nil {
			r.closeReuseFile(rec.ID, stage)
			return nil, fence
		}
		if err := ctx.Err(); err != nil {
			r.closeReuseFile(rec.ID, stage)
			return nil, err
		}
		if err == nil {
			if cloned && r.Logf != nil {
				r.Logf("download %s placed by reflink from %s", rec.ID, src.Locator)
			}
			return stage, nil
		}
		if stage != nil {
			err = errors.Join(err, stage.close())
		}
		if r.Logf != nil {
			r.Logf("download %s skipped a reuse candidate at %s: %v", rec.ID, stagePath, err)
		}
		if errors.Is(err, errReuseCustody) || errors.Is(err, os.ErrExist) {
			// Something else holds this attempt's staging name. Ordinary
			// sources can continue using their own partial.
			break
		}
	}
	return nil, nil
}

func reuseStage(partial, id string, epoch int64) string {
	return partial + "." + id + "." + strconv.FormatInt(epoch, 10) + ".reuse"
}

var errReuseCustody = errors.New("download: the held reuse file no longer names one regular file")

// reuseFile holds the file created exclusively for this attempt. Proof is
// attached to that handle, and path rechecks compare its observed identity.
type reuseFile struct {
	path     string
	held     fileid.Handle
	size     int64
	stamp    os.FileInfo
	digest   string
	moved    bool
	keepName bool
}

func createReuseFile(ctx context.Context, path string) (*reuseFile, error) {
	parent, err := fileid.Open(ctx, fileid.Self, filepath.Dir(path), fileid.Options{Links: fileid.RefuseLinks})
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	held, err := fileid.CreateExclusive(parent, filepath.Base(path))
	if err != nil {
		return nil, err
	}
	return &reuseFile{path: path, held: held}, nil
}

func regularReuseFile(h fileid.Handle, want fileid.FileID) (os.FileInfo, error) {
	info, err := h.File().Stat()
	if err != nil {
		return nil, errors.Join(errReuseCustody, err)
	}
	id := h.FileID()
	if !info.Mode().IsRegular() || id.Links() != 1 || !want.Equal(id) {
		return nil, errReuseCustody
	}
	return info, nil
}

func (s *reuseFile) verify(ctx context.Context, digest string, beat func()) error {
	file := s.held.File()
	before, err := regularReuseFile(s.held, s.held.FileID())
	if err != nil {
		return err
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	hash := sha256.New()
	n, err := copyReporting(ctx, hash, file, s.size, func(int64, int64) { beat() })
	if err != nil {
		return err
	}
	if n != s.size || !sameDigest(contentdigest.Hex(hash.Sum(nil)), digest) {
		return ErrDigestMismatch
	}
	s.stamp, s.digest = before, digest
	return s.recheck(ctx)
}

func (s *reuseFile) recheck(ctx context.Context) error {
	current, err := fileid.Open(ctx, fileid.Self, s.path, fileid.Options{Links: fileid.RefuseLinks})
	if err != nil {
		return errors.Join(errReuseCustody, err)
	}
	defer current.Close()
	info, err := regularReuseFile(current, s.held.FileID())
	if err != nil {
		return err
	}
	if s.stamp != nil && (info.Size() != s.stamp.Size() || !info.ModTime().Equal(s.stamp.ModTime())) {
		return errReuseCustody
	}
	return nil
}

func (s *reuseFile) close() error {
	if s.moved || s.keepName {
		return s.held.Close()
	}
	ctx := context.Background()
	parent, err := fileid.Open(ctx, fileid.Self, filepath.Dir(s.path), fileid.Options{Links: fileid.RefuseLinks})
	if err == nil {
		err = removeReuseName(ctx, parent, filepath.Base(s.path), s.held.FileID())
		err = errors.Join(err, parent.Close())
	}
	return errors.Join(err, s.held.Close())
}

func (r *Runner) closeReuseFile(id string, staged *reuseFile) {
	if staged == nil {
		return
	}
	if err := staged.close(); err != nil && !errors.Is(err, os.ErrNotExist) && r.Logf != nil {
		r.Logf("download %s kept the uncertain reuse file %s: %v", id, staged.path, err)
	}
}

// snapshotStoreFile opens a normal source and creates a new stage in the
// partial's folder. The source's digest is established by hashing the stage.
func snapshotStoreFile(ctx context.Context, src, path string, wantSize int64, check func(string, int64) error, beat func()) (*reuseFile, bool, error) {
	in, err := fileid.Open(ctx, fileid.Self, src, fileid.Options{Links: fileid.RefuseLinks, Read: true})
	if err != nil {
		return nil, false, err
	}
	defer in.Close()
	st, err := in.File().Stat()
	if err != nil {
		return nil, false, err
	}
	if !st.Mode().IsRegular() || wantSize > 0 && st.Size() != wantSize {
		return nil, false, ErrDigestMismatch
	}
	stage, err := createReuseFile(ctx, path)
	if err != nil {
		return nil, false, err
	}
	stage.size = st.Size()
	cloned, err := stage.copyFrom(ctx, in.File(), check, beat)
	return stage, cloned, err
}

func (s *reuseFile) copyFrom(ctx context.Context, source *os.File, check func(string, int64) error, beat func()) (bool, error) {
	out := s.held.File()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := cloneHeld(source, out, s.size, beat); err == nil {
		return true, out.Chmod(0o644)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if check != nil {
		if err := check(filepath.Dir(s.path), s.size); err != nil {
			return false, err
		}
	}
	if err := out.Truncate(0); err != nil {
		return false, err
	}
	if _, err := source.Seek(0, io.SeekStart); err != nil {
		return false, err
	}
	n, err := copyReporting(ctx, out, io.LimitReader(source, s.size), s.size, func(int64, int64) { beat() })
	if err != nil {
		return false, err
	}
	if n != s.size {
		return false, io.ErrUnexpectedEOF
	}
	return false, errors.Join(out.Chmod(0o644), out.Sync())
}

// deliverReuse tries the verified stage first, then a newly verified copy
// beside final. Neither path promotes anything through the shared partial.
func (r *Runner) deliverReuse(ctx context.Context, id string, epoch int64, stage *reuseFile, final string, check func(string, int64) error, checkSink func() (bool, error)) (job.Want, error) {
	if checkSink == nil {
		if err := os.MkdirAll(filepath.Dir(final), 0o755); err != nil {
			return job.WantRun, err
		}
	}
	want, attempted, err := r.renameReuse(ctx, id, epoch, stage, final, checkSink)
	if !attempted || err == nil {
		return want, err
	}
	hctx, keep := r.keep(ctx, id, epoch)
	copy, copyErr := createReuseFile(hctx, final+"."+id+"."+strconv.FormatInt(epoch, 10)+".delivering")
	defer r.closeReuseFile(id, copy)
	if copyErr == nil {
		copy.size = stage.size
		_, copyErr = copy.copyFrom(hctx, stage.held.File(), check, keep.beat)
	}
	if copyErr == nil {
		copyErr = copy.verify(hctx, stage.digest, keep.beat)
	}
	if fence := keep.stop(); fence != nil {
		return job.WantRun, fence
	}
	if copyErr != nil {
		return job.WantRun, copyErr
	}
	want, _, err = r.renameReuse(ctx, id, epoch, copy, final, checkSink)
	if copy.keepName {
		stage.keepName = true
	}
	return want, err
}

func (r *Runner) renameReuse(ctx context.Context, id string, epoch int64, stage *reuseFile, final string, checkSink func() (bool, error)) (want job.Want, attempted bool, err error) {
	if err := ctx.Err(); err != nil {
		return job.WantRun, false, err
	}
	if checkSink != nil {
		// Keep the verified name if the waiting folder check or a subsequent
		// fence refuses placement. Closing the handle needs no pathname.
		stage.keepName = true
		if err := prepareDeliveryFolder(final, checkSink); err != nil {
			return job.WantRun, false, err
		}
		if err := ctx.Err(); err != nil {
			return job.WantRun, false, err
		}
	}
	current, err := r.Store.Renew(id, epoch, r.LeaseTTL)
	if err != nil {
		return job.WantRun, false, err
	}
	if want := current.Wants(); want != job.WantRun {
		return want, false, nil
	}
	if err := stage.recheck(ctx); err != nil {
		return job.WantRun, false, fmt.Errorf("%s: %w", stage.path, err)
	}
	stage.keepName = false
	err = renameFile(stage.path, final)
	stage.moved = err == nil
	return job.WantRun, true, err
}
