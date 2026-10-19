package download

import (
	"testing"
	"time"
)

// [DL-R58] The pool grows one job per window while every slot is busy and
// the throughput rises with each job, stops at PoolMax, takes back a job that
// did not help, gives up a job when a full pool's throughput falls, and falls
// back to PoolMin near the disk's floor.
func TestThePoolFollowsTheThroughput(t *testing.T) {
	const window = time.Second
	at := time.Unix(1000, 0)
	var moved int64
	p := &pool{size: PoolMin, at: at}
	// step moves rate bytes per second per job for one window.
	step := func(perJob int64, busy, floor bool) int {
		at = at.Add(window)
		moved += perJob * int64(p.size)
		return p.decide(at, moved, window, busy, floor)
	}

	// Each job adds the same rate: the pool grows to its bound.
	for want := PoolMin + 1; want <= PoolMax; want++ {
		if got := step(100, true, false); got != want {
			t.Fatalf("grew to %d, want %d", got, want)
		}
		if got := step(100, true, false); got != want {
			t.Fatalf("kept %d, want %d", got, want)
		}
	}
	if got := step(100, true, false); got != PoolMax {
		t.Fatalf("passed its bound: %d", got)
	}

	// Idle slots say nothing about the size.
	p = &pool{size: PoolMin, at: at, moved: moved}
	if got := step(100, false, false); got != PoolMin {
		t.Fatalf("grew with idle slots: %d", got)
	}

	// A job that adds nothing is taken back, and the size holds.
	if got := step(100, true, false); got != PoolMin+1 {
		t.Fatalf("did not try a job: %d", got)
	}
	at = at.Add(window)
	moved += 100 * PoolMin // the total stayed where it was
	if got := p.decide(at, moved, window, true, false); got != PoolMin {
		t.Fatalf("kept a job that did not help: %d", got)
	}
	if got := step(100, true, false); got != PoolMin {
		t.Fatalf("tried again inside the hold: %d", got)
	}
	at = at.Add(poolHold)
	p.at = at
	p.moved = moved
	if got := step(100, true, false); got != PoolMin+1 {
		t.Fatalf("did not try again after the hold: %d", got)
	}
	step(100, true, false)

	// A full pool whose throughput falls gives up a job.
	size := p.size
	if got := step(20, true, false); got != size-1 {
		t.Fatalf("kept %d jobs on a falling throughput, want %d", got, size-1)
	}

	// Near the floor the pool runs its least.
	p.size = PoolMax
	if got := step(100, true, true); got != PoolMin {
		t.Fatalf("near the floor: %d", got)
	}
}

// A runner with Workers set keeps that many, whatever the throughput.
func TestWorkersFixThePool(t *testing.T) {
	r := &Runner{Workers: 5}
	if got := r.poolSize(time.Now(), true); got != 5 {
		t.Fatalf("pool %d", got)
	}
	r = &Runner{}
	if got := r.poolSize(time.Now(), true); got != PoolMin {
		t.Fatalf("an adaptive pool starts at %d", got)
	}
}
