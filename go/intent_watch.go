package download

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// watchRunIntent covers source planning and quiet requests before any bytes
// arrive. It reads one owned operation on each of the store's change events
// and at its lease's expiry; progress callbacks keep their existing checkpoint
// and renewal responsibilities. A read can fail for a moment on Windows while
// the record is being replaced, so a failed read waits for the next change. A
// record that stays unreadable past the lease's last known expiry fences the
// run: the run stops and its caller is told why. The returned function joins
// it.
func (r *Runner) watchRunIntent(ctx context.Context, id string, epoch int64, intent func(job.Want), cancel context.CancelFunc) func() error {
	done, exited := make(chan struct{}), make(chan struct{})
	var once sync.Once
	var fence error // Read only after exited closes.
	// Subscribed before the first read: a write during it is signalled.
	changes := job.WatchChanges(r.Store)
	go func() {
		defer close(exited)
		defer changes.Close()
		var expiry *time.Timer
		var expires time.Time // the lease's expiry at the last successful read
		defer func() {
			if expiry != nil {
				expiry.Stop()
			}
		}()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			default:
			}
			record, err := r.Store.Load(id)
			switch {
			case errors.Is(err, job.ErrNotFound):
				fence = err
			case err != nil:
				if !expires.IsZero() && !time.Now().Before(expires) {
					fence = fmt.Errorf("download: %s could not be read for a pause or cancel: %w", id, err)
				}
			case record.Lease.Epoch != epoch:
				fence = job.ErrStaleEpoch
			case record.State.Terminal():
				fence = job.ErrTerminal
			case record.Lease.Owner != r.Owner || time.Now().After(record.Lease.ExpiresAt.Time):
				fence = job.ErrLeaseExpiry
			case record.Wants() != job.WantRun:
				intent(record.Wants())
				return
			}
			if fence != nil {
				cancel()
				return
			}
			// A lease lapses without a write: one timer at its expiry.
			if err == nil {
				expires = record.Lease.ExpiresAt.Time
			}
			if expiry != nil {
				expiry.Stop()
			}
			var lapsed <-chan time.Time
			if !expires.IsZero() {
				expiry = time.NewTimer(time.Until(expires))
				lapsed = expiry.C
			}
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-changes.Changes():
			case <-lapsed:
			}
		}
	}()
	return func() error {
		once.Do(func() { close(done) })
		<-exited
		return fence
	}
}
