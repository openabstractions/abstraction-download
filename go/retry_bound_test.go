package download

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
)

// unreachable is a source that never answers.
type unreachable struct{}

var errUnreachable = errors.New("dial tcp: connection refused")

func (unreachable) Schemes() []string          { return []string{"https"} }
func (unreachable) Capabilities() []Capability { return nil }
func (unreachable) Fetch(context.Context, Request) (Result, error) {
	return Result{}, errUnreachable
}

func TestUnreachableSourceEndsFailedAtLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		store, err := job.NewFileStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		final := filepath.Join(dir, "out", "model.bin")
		id, err := Submit(store, Spec{
			Sources: []Source{{Scheme: "https", Locator: "https://example.invalid/model.bin"}},
			Sink:    Sink{Final: final, Partial: final + ".part"},
		})
		if err != nil {
			t.Fatal(err)
		}
		r := NewRunner(store, "test-runner")
		r.Wake = refusingReuseWake{}
		r.Fetchers = NewFetchers(unreachable{})
		r.Lifetime = time.Hour
		var rec *job.Record
		for attempts := 0; ; attempts++ {
			runErr := r.Run(t.Context(), id)
			if rec, err = store.Load(id); err != nil {
				t.Fatal(err)
			}
			if rec.State == job.StateFailed {
				if !errors.Is(runErr, errUnreachable) {
					t.Fatalf("final run returned %v", runErr)
				}
				break
			}
			if rec.CreatedAt.Add(r.Lifetime).Before(time.Now()) {
				t.Fatalf("job still %s after its lifetime, %d attempts", rec.State, attempts)
			}
			time.Sleep(time.Until(RetryAfter(rec)))
		}
		if !strings.Contains(rec.Error, errUnreachable.Error()) || !strings.Contains(rec.Error, "gave up") {
			t.Fatalf("failed job reports %q", rec.Error)
		}
		if LastFailure(rec) == nil || !Permanent(LastFailure(rec)) {
			t.Fatalf("failed job's last failure is %v", LastFailure(rec))
		}
	})
}

// A person's retry of a job that gave up at its lifetime is a new attempt with
// its own lifetime: it gets a new record created at the retry, and a failing
// source is retried again instead of ending the attempt at once.
func TestARetryAfterTheLifetimeStartsAFreshLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		store, err := job.NewFileStore(dir)
		if err != nil {
			t.Fatal(err)
		}
		r := NewRunner(store, "test-runner")
		r.Wake = refusingReuseWake{}
		r.Fetchers = NewFetchers(unreachable{})
		r.Lifetime = time.Hour
		svc := idleClient(r)
		final := filepath.Join(dir, "out", "model.bin")
		spec := Spec{Sources: []Source{{Scheme: "https", Locator: "https://example.invalid/model.bin"}}, Sink: Sink{Final: final, Partial: final + ".part"}}
		first, _, err := svc.ResumeOrSubmit(spec)
		if err != nil {
			t.Fatal(err)
		}
		for {
			_ = r.Run(t.Context(), first.ID())
			rec, err := store.Load(first.ID())
			if err != nil {
				t.Fatal(err)
			}
			if rec.State == job.StateFailed {
				break
			}
			if rec.CreatedAt.Add(r.Lifetime).Before(time.Now()) {
				t.Fatalf("first attempt still %s after its lifetime", rec.State)
			}
			time.Sleep(time.Until(RetryAfter(rec)))
		}
		retried := time.Now().Truncate(time.Millisecond)
		second, outcome, err := svc.ResumeOrSubmit(spec)
		if err != nil {
			t.Fatal(err)
		}
		if second.ID() == first.ID() || outcome.Decision != Submitted {
			t.Fatalf("retry reused %s (decision %q), want a new attempt", second.ID(), outcome.Decision)
		}
		_ = r.Run(t.Context(), second.ID())
		rec, err := store.Load(second.ID())
		if err != nil {
			t.Fatal(err)
		}
		if rec.CreatedAt.Before(retried) || rec.State == job.StateFailed {
			t.Fatalf("retry created %v (retried %v), state %s: %q", rec.CreatedAt.Time, retried, rec.State, rec.Error)
		}
	})
}
