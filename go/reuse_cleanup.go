package download

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/openabstractions/abstraction-identity/fileid"
	job "github.com/openabstractions/abstraction-job/go"
)

// reuseWork recognizes precisely the scratch file of this job in the store's
// reserved work folder. A custom or absolute sink has no removal authority.
func reuseWork(store job.Store, id, partial string) bool {
	scratch, ok := store.(job.Scratch)
	return ok && scratch.Root() != "" && fileid.SafeName(id) == nil &&
		filepath.Clean(partial) == filepath.Clean(scratch.WorkPath(id)) &&
		filepath.Clean(partial) == filepath.Join(scratch.Root(), "work", id)
}

func openReuseWork(ctx context.Context, store job.Store) (fileid.Handle, error) {
	root, err := fileid.Open(ctx, fileid.Self, localRoot(store), fileid.Options{Links: fileid.RefuseLinks})
	if err != nil {
		return fileid.Handle{}, err
	}
	defer root.Close()
	return root.Beneath("work", fileid.Options{Read: true})
}

// cleanReuseStages considers earlier epochs under the current lease. Paths
// outside the reserved work folder are only named in the run log.
func (r *Runner) cleanReuseStages(ctx context.Context, id, partial string, epoch int64) {
	if epoch <= 1 {
		return
	}
	reserved := reuseWork(r.Store, id, partial)
	var work fileid.Handle
	var err error
	if reserved {
		work, err = openReuseWork(ctx, r.Store)
	} else {
		work, err = fileid.Open(ctx, fileid.Self, filepath.Dir(partial), fileid.Options{Links: fileid.RefuseLinks, Read: true})
	}
	if err != nil {
		return
	}
	defer work.Close()
	prefix := filepath.Base(partial) + "." + id + "."
	const maxRemoved = 16
	removed := 0
	for removed < maxRemoved && ctx.Err() == nil {
		names, readErr := work.File().Readdirnames(32)
		for _, name := range names {
			number, match := strings.CutPrefix(name, prefix)
			if !match {
				continue
			}
			number, match = strings.CutSuffix(number, ".reuse")
			old, err := strconv.ParseInt(number, 10, 64)
			if !match || err != nil || old < 1 || old >= epoch || strconv.FormatInt(old, 10) != number {
				continue
			}
			if !reserved {
				if r.Logf != nil {
					r.Logf("download %s kept the older reuse file outside its work folder: %s", id, filepath.Join(filepath.Dir(partial), name))
				}
				continue
			}
			if _, err := r.Store.Load(name); !errors.Is(err, job.ErrNotFound) {
				continue
			}
			file, err := work.Beneath(name, fileid.Options{})
			if err != nil {
				continue
			}
			current, err := r.Store.Renew(id, epoch, r.LeaseTTL)
			if err != nil || current.Wants() != job.WantRun {
				file.Close()
				return
			}
			removeErr := removeReuseName(ctx, work, name, file.FileID())
			file.Close()
			if removeErr != nil {
				if r.Logf != nil {
					r.Logf("download %s kept the uncertain older reuse file %s: %v", id, name, removeErr)
				}
				continue
			}
			removed++
			if removed == maxRemoved {
				return
			}
		}
		if readErr != nil {
			return
		}
	}
}

// reusePartial remembers the managed partial without keeping a handle across
// delivery. Cleanup reopens the same work folder after recording transferred.
type reusePartial struct {
	dir   fileid.FileID
	file  fileid.FileID
	stamp os.FileInfo
}

func observeReusePartial(ctx context.Context, store job.Store, id, partial string) reusePartial {
	if !reuseWork(store, id, partial) {
		return reusePartial{}
	}
	work, err := openReuseWork(ctx, store)
	if err != nil {
		return reusePartial{}
	}
	defer work.Close()
	held, err := work.Beneath(id, fileid.Options{})
	if err != nil {
		return reusePartial{}
	}
	defer held.Close()
	info, err := regularReuseFile(held, held.FileID())
	if err != nil {
		return reusePartial{}
	}
	return reusePartial{work.FileID(), held.FileID(), info}
}

func (r *Runner) removeReusedPartial(id string, before reusePartial) {
	if before.stamp == nil {
		return
	}
	ctx := context.Background()
	work, err := openReuseWork(ctx, r.Store)
	if err == nil {
		defer work.Close()
		err = before.remove(ctx, work, id)
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) && r.Logf != nil {
		r.Logf("download %s kept the uncertain partial: %v", id, err)
	}
}

func (before reusePartial) remove(ctx context.Context, work fileid.Handle, id string) error {
	if !before.dir.Equal(work.FileID()) {
		return errReuseCustody
	}
	current, err := work.Beneath(id, fileid.Options{})
	if err != nil {
		return err
	}
	defer current.Close()
	info, err := regularReuseFile(current, before.file)
	if err != nil {
		return err
	}
	if info.Size() != before.stamp.Size() || !info.ModTime().Equal(before.stamp.ModTime()) {
		return errReuseCustody
	}
	return removeReuseName(ctx, work, id, before.file)
}
