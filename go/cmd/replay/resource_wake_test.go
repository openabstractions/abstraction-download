package main

import (
	"context"
	"errors"
	"testing"
	"time"

	job "github.com/openabstractions/abstraction-job/go"
	resclient "github.com/openabstractions/abstraction-resource/go/client"
	"github.com/openabstractions/abstraction-resource/go/wake"
)

type answeringLeases struct {
	outcome resclient.AcquireOutcome
	err     error
}

func (a answeringLeases) AcquireContext(context.Context, string, int64, time.Duration) (resclient.AcquireResult, error) {
	return resclient.AcquireResult{Outcome: a.outcome}, a.err
}

func (answeringLeases) RenewContext(context.Context, string) (resclient.LeaseChange, error) {
	return resclient.LeaseChange{}, nil
}

func (answeringLeases) ReleaseContext(context.Context, string) (resclient.LeaseChange, error) {
	return resclient.LeaseChange{}, nil
}

// Without a runtime's resource service the fixture holds the machine itself;
// a service's refusal stays a refusal and never becomes a platform hold.
func TestResourceWakeFallsBackOnlyWithoutAService(t *testing.T) {
	t.Setenv("ABSTRACTION_RESOURCE_ENDPOINT", "")
	if _, err := (resourceWake{}).Hold("replay", "no service"); !errors.Is(err, job.ErrAbsent) {
		t.Fatalf("no endpoint: %v, want job.ErrAbsent", err)
	}
	if _, err := holdThrough(answeringLeases{err: errors.New("nothing answered")}, "replay", "silent"); !errors.Is(err, job.ErrAbsent) {
		t.Fatalf("silent service: %v, want job.ErrAbsent", err)
	}
	for _, outcome := range []resclient.AcquireOutcome{resclient.AcquireOutcomeUnavailable, resclient.AcquireOutcomeNotPermitted} {
		_, err := holdThrough(answeringLeases{outcome: outcome}, "replay", "refused")
		if err == nil || errors.Is(err, job.ErrAbsent) {
			t.Fatalf("%s: %v, want the service's refusal", outcome, err)
		}
		if !errors.Is(err, wake.ErrRefused) && !errors.Is(err, wake.ErrNotPermitted) {
			t.Fatalf("%s: %v", outcome, err)
		}
	}
}
