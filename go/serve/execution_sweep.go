package serve

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"time"

	download "github.com/openabstractions/abstraction-download/go"
	job "github.com/openabstractions/abstraction-job/go"
)

const (
	sweepReadRetry  = 100 * time.Millisecond
	sweepRetryLimit = time.Second
	// An external transfer, file delivery or group publication can change
	// without a Job write. Pending work arms its next status check.
	externalStatusEvery = time.Second
)

type executionJobs struct {
	jobs         []*job.Record
	dependencies map[string]job.State
}

func readExecutionJobs(store job.Store) (executionJobs, error) {
	all, err := store.List()
	var unread *job.ErrUnreadable
	if err != nil && !errors.As(err, &unread) {
		return executionJobs{}, err
	}
	var current executionJobs
	for _, rec := range all {
		if rec.Kind != download.Kind || (rec.State.Terminal() && (!rec.Delegated() || rec.Delegation.Delivered)) {
			continue
		}
		current.jobs = append(current.jobs, rec)
		if deps := rec.Dependencies(); deps != nil {
			if current.dependencies == nil {
				current.dependencies = make(map[string]job.State)
			}
			for _, id := range deps.After {
				current.dependencies[id] = ""
			}
		}
	}
	for _, rec := range all {
		if _, dependedOn := current.dependencies[rec.ID]; dependedOn {
			current.dependencies[rec.ID] = rec.State
		}
	}
	return current, err
}

func sameExecutionJobs(first, second executionJobs) bool {
	if len(first.jobs) != len(second.jobs) || !reflect.DeepEqual(first.dependencies, second.dependencies) {
		return false
	}
	for i, old := range first.jobs {
		a, b := *old, *second.jobs[i]
		// DelegateAll may claim and release a waiting job without finding a
		// delegate. That round trip changes bookkeeping but offers no work.
		// The exact lease and retry deadlines are recomputed independently.
		a.UpdatedAt, b.UpdatedAt = job.Timestamp{}, job.Timestamp{}
		a.Progress.UpdatedAt, b.Progress.UpdatedAt = job.Timestamp{}, job.Timestamp{}
		a.Lease.Epoch, b.Lease.Epoch = 0, 0
		a.Lease.ExpiresAt, b.Lease.ExpiresAt = job.Timestamp{}, job.Timestamp{}
		if !reflect.DeepEqual(a, b) {
			return false
		}
	}
	return true
}

func nextExecutionSweep(runner *download.Runner, current executionJobs, now time.Time) (time.Time, bool, bool) {
	var next time.Time
	runnable, deferred := false, false
	for _, rec := range current.jobs {
		at, ready := runner.SweepSchedule(rec, now)
		runnable = runnable || ready
		if ready && (rec.State == job.StateTransferred || rec.Dependencies() != nil) {
			// Group publication can happen after its Job rows stop changing.
			// The next pass uses Orphans to check authoritative eligibility.
			deferred = true
		} else if rec.State != job.StateTransferred && rec.Delegated() && !rec.Delegation.Delivered {
			if _, supported := runner.Delegators.BySystem(rec.Delegation.System); supported {
				deferred = true
			}
		}
		next = earliestSweep(next, at)
	}
	return next, runnable, deferred
}

func earliestSweep(first, second time.Time) time.Time {
	if !second.IsZero() && (first.IsZero() || second.Before(first)) {
		return second
	}
	return first
}

// followExecution arms the Job observer before the first read and sweep. A
// notification asks for one read. Job's existing recovery and safety signals
// remain in use, but identical records do not trigger another sweep.
func followExecution(ctx context.Context, runner *download.Runner, costChanged <-chan struct{}, onError func(error)) error {
	changes := job.WatchChanges(runner.Store)
	defer changes.Close()
	mechanism := changes.Mechanism()
	var last executionJobs
	var workDue, externalDue, retryRead, retryWork time.Time
	readDelay := sweepReadRetry
	retryDelay := sweepReadRetry
	var unread bool
	force := true
	for ctx.Err() == nil {
		current, err := readExecutionJobs(runner.Store)
		now := time.Now()
		workReady := earliestSweep(earliestSweep(workDue, externalDue), retryWork)
		due := !workReady.IsZero() && !now.Before(workReady)
		if !retryRead.IsZero() && !now.Before(retryRead) {
			retryRead = time.Time{}
		}
		if err != nil {
			if !unread {
				unread = true
				if onError != nil {
					onError(fmt.Errorf("download execution watch: %w", err))
				}
			}
			if retryRead.IsZero() {
				retryRead = now.Add(readDelay)
				readDelay = min(readDelay*2, sweepRetryLimit)
			}
		} else {
			force = force || unread
			unread = false
			retryRead = time.Time{}
			readDelay = sweepReadRetry
		}
		// A partial read still supplies usable jobs. After a total failure,
		// retain deadlines from the last successful observation until their turn.
		changed := !sameExecutionJobs(current, last)
		var partial *job.ErrUnreadable
		var deferred bool
		if err == nil || errors.As(err, &partial) {
			last = current
			workDue, _, deferred = nextExecutionSweep(runner, current, now)
		} else {
			changed = false
			if !workDue.IsZero() && !now.Before(workDue) {
				workDue = time.Time{}
			}
			deferred = !externalDue.IsZero()
		}
		if ctx.Err() != nil {
			return nil
		}
		if force || due || changed {
			_, _, _, _, problems := Pass(ctx, runner)
			completed := time.Now()
			retryWork = time.Time{}
			for _, err := range problems {
				if onError != nil {
					onError(fmt.Errorf("download execution: %w", err))
				}
			}
			if len(problems) != 0 && ctx.Err() == nil {
				// Use the latest durable deadlines after an attempted pass.
				// A normal retry/backoff write already supplies its own time.
				after, err := readExecutionJobs(runner.Store)
				if err != nil && !errors.As(err, &partial) {
					after = last
				}
				now := time.Now()
				var runnable bool
				workDue, runnable, deferred = nextExecutionSweep(runner, after, now)
				if runnable {
					retryWork = now.Add(retryDelay)
					retryDelay = min(retryDelay*2, sweepRetryLimit)
				}
			}
			if retryWork.IsZero() {
				retryDelay = sweepReadRetry
			}
			if deferred {
				externalDue = completed.Add(externalStatusEvery)
			}
		}
		if !deferred {
			externalDue = time.Time{}
		}
		force = false
		next := earliestSweep(earliestSweep(workDue, externalDue), earliestSweep(retryWork, retryRead))
		var timer *time.Timer
		var ready <-chan time.Time
		if !next.IsZero() {
			timer = time.NewTimer(time.Until(next))
			ready = timer.C
		}
		select {
		case <-ctx.Done():
		case _, open := <-changes.Changes():
			if !open {
				if timer != nil {
					timer.Stop()
				}
				return errors.New("download execution: Job watch closed")
			}
			if currentMechanism := changes.Mechanism(); currentMechanism != mechanism {
				mechanism, force = currentMechanism, true
			}
		case <-costChanged:
			force = true
		case <-ready:
		}
		if timer != nil {
			timer.Stop()
		}
	}
	return nil
}
