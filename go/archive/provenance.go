package archive

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"

	"github.com/openabstractions/abstraction-download/go/internal/provenance"
)

// An entry OA writes carries its provenance beside it, in
// sha256/<hex>.source: the bounds of the sources that delivered its bytes
// (DL-R54). It names a credential by name and host, and a locator only by its
// SHA-256; it never holds a locator or a secret. An entry without one is
// open: the person placed it, or 0.8.x wrote it. An entry whose sidecar
// cannot be read is reused by no job.

// sidecarSuffix names an entry's provenance beside it.
const sidecarSuffix = ".source"

// queueBoundSuffix names a queued copy's provenance in the write-back queue.
const queueBoundSuffix = ".bound"

// errUnreadableProvenance marks an entry whose sidecar cannot be read.
var errUnreadableProvenance = errors.New("its provenance cannot be read, so no download takes it")

// sidecarPath is <folder>\sha256\<sha>.source, built from a validated digest.
func sidecarPath(folder, sha string) (string, error) {
	entry, err := entryPath(folder, sha)
	if err != nil {
		return "", err
	}
	return entry + sidecarSuffix, nil
}

// readSidecar reads the provenance of OA's content-name entry for sha as
// untrusted input. present is false for an entry with no sidecar, which is
// open. Any other failure is an error, and the entry is taken by nobody.
func readSidecar(ctx context.Context, folder, sha string) (bounds []provenance.Bound, present bool, err error) {
	return readSidecarOwned(ctx, folder, sha, nil)
}

func readSidecarOwned(ctx context.Context, folder, sha string, work *archiveProofWork) (bounds []provenance.Bound, present bool, err error) {
	if !validSHA256Hex(sha) {
		return nil, false, errBadDigest
	}
	held, info, _, err := openArchiveMemberOwned(ctx, folder, "sha256/"+sha+sidecarSuffix, true, probeTimeout, work)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	var reader io.Reader = &stallFile{f: held.File}
	if work == nil {
		defer held.Close()
	} else {
		work.sidecar = held
		reader = &archiveProofReader{work: work, source: held.File}
	}
	if !info.Mode().IsRegular() || info.Size() > provenance.MaxBytes {
		return nil, true, errUnreadableProvenance
	}
	raw, err := io.ReadAll(io.LimitReader(readerContext{ctx, reader}, provenance.MaxBytes+1))
	if err != nil {
		return nil, true, err
	}
	bounds, err = provenance.Parse(raw)
	if err != nil {
		return nil, true, errUnreadableProvenance
	}
	return bounds, true, nil
}

// writeSidecar puts bounds beside sha's entry, through a temporary name and
// a rename, before the entry itself is renamed into place.
func writeSidecar(ctx context.Context, folder, sha string, bounds []provenance.Bound) error {
	path, err := sidecarPath(folder, sha)
	if err != nil {
		return err
	}
	partial := path + ".partial"
	if err := refuseLinks(ctx, path, partial); err != nil {
		return err
	}
	out, err := openWithin(partial, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	guarded := &stallFile{f: out}
	raw := provenance.Marshal(bounds)
	if _, err := guarded.Write(raw); err != nil {
		out.Close()
		os.Remove(partial)
		return err
	}
	if _, err := guarded.wait(func() (int, error) { return 0, out.Sync() }); err != nil {
		out.Close()
		os.Remove(partial)
		return err
	}
	if err := out.Close(); err != nil {
		os.Remove(partial)
		return err
	}
	if err := os.Rename(partial, path); err != nil {
		os.Remove(partial)
		return err
	}
	return nil
}

// removeSidecar takes away a sidecar left beside sha's entry, refusing a
// link. A missing one is no error.
func removeSidecar(ctx context.Context, folder, sha string) error {
	path, err := sidecarPath(folder, sha)
	if err != nil {
		return err
	}
	if err := refuseLinks(ctx, path); err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// queueBound writes a queued copy's provenance beside it. Bounds already
// queued for the same SHA-256 that are open stay open: the same bytes
// arrived from an open source.
func queueBound(pending string, bounds []provenance.Bound) error {
	path := pending + queueBoundSuffix
	if raw, err := os.ReadFile(path); err == nil {
		if kept, err := provenance.Parse(raw); err == nil && len(kept) == 0 {
			return nil
		}
	}
	tmp := path + ".partial"
	if err := os.WriteFile(tmp, provenance.Marshal(bounds), 0600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// queuedBound reads a queued copy's provenance. present is false for a copy
// queued by an earlier runtime, which writes no sidecar.
func queuedBound(queue, sha string) (bounds []provenance.Bound, present bool, err error) {
	raw, err := os.ReadFile(filepath.Join(queue, sha+queueBoundSuffix))
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}
	bounds, err = provenance.Parse(raw)
	return bounds, true, err
}
