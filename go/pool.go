package download

import (
	"sync"
	"time"
)

// The job pool adapts between PoolMin and PoolMax jobs when Runner.Workers is
// zero [DL-R58].
const (
	// PoolMin is the size the pool starts at and never goes below.
	PoolMin = 3
	// PoolMax is the most jobs the pool runs at once.
	PoolMax = 8
)

const (
	// poolGain is how much a window's throughput must rise over the last one
	// for the pool to keep the job it added.
	poolGain = 1.05
	// poolFall is the share of its settled throughput below which a full pool
	// gives up one job.
	poolFall = 0.7
	// poolHold is how long the pool keeps its size after a step that did not
	// help, before it tries again.
	poolHold = 30 * time.Second
	// poolFloorMargin is how close to the disk's floor (DL-R45) the volume
	// holding the downloads may come before the pool falls back to PoolMin.
	poolFloorMargin = 4 << 30
)

// DefaultPoolWindow is how long the pool measures throughput between two
// decisions when Runner.PoolWindow is zero.
const DefaultPoolWindow = 2 * time.Second

// pool is the adaptive job pool. It grows by one job per window while every
// slot is busy, work waits and the total throughput rose with the last job
// added; it takes the last job back when that step did not help, and holds
// its size for poolHold. A full pool whose throughput falls well below what
// it settled at gives up one job, and a disk near its floor brings it back to
// PoolMin. It never stops a running job: a smaller pool starts nothing new
// until fewer jobs run than its size.
type pool struct {
	mu      sync.Mutex
	size    int
	at      time.Time
	moved   int64
	settled float64 // bytes per second the pool measured at its current size
	before  float64 // bytes per second before the last growth
	grew    bool    // the last decision added a job
	hold    time.Time
}

// poolSize is the number of jobs Adopt may run now: Workers when set, else
// the adaptive pool's size.
func (r *Runner) poolSize(now time.Time, busy bool) int {
	if r.Workers > 0 {
		return r.Workers
	}
	window := r.PoolWindow
	if window <= 0 {
		window = DefaultPoolWindow
	}
	return r.thePool().decide(now, r.moved.Load(), window, busy, r.nearFloor())
}

// thePool is the runner's adaptive pool, made at PoolMin on first use.
func (r *Runner) thePool() *pool {
	r.poolOnce.Do(func() { r.jobs = &pool{size: PoolMin, at: time.Now(), moved: r.moved.Load()} })
	return r.jobs
}

// currentPool is the pool's size as last decided, or Workers when set.
func (r *Runner) currentPool() int {
	if r.Workers > 0 {
		return r.Workers
	}
	p := r.thePool()
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.size
}

// decide takes one window's measurement when a window has passed and returns
// the pool's size. busy reports that every slot runs a job and more work
// waits.
func (p *pool) decide(now time.Time, moved int64, window time.Duration, busy, nearFloor bool) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if nearFloor {
		if p.size > PoolMin {
			p.size, p.grew, p.settled = PoolMin, false, 0
		}
		p.at, p.moved = now, moved
		return p.size
	}
	elapsed := now.Sub(p.at)
	if elapsed < window {
		return p.size
	}
	rate := float64(moved-p.moved) / elapsed.Seconds()
	p.at, p.moved = now, moved
	switch {
	case p.grew:
		p.grew = false
		if rate < p.before*poolGain {
			// The job added last brought nothing: take it back and keep
			// this size for a while.
			p.size = max(PoolMin, p.size-1)
			p.settled = p.before
			p.hold = now.Add(poolHold)
		} else {
			p.settled = rate
		}
	case !busy:
		// Fewer jobs run than the pool holds, so the throughput says nothing
		// about its size.
	case p.settled > 0 && rate < p.settled*poolFall && p.size > PoolMin:
		p.size--
		p.settled = rate
		p.hold = now.Add(poolHold)
	case p.size < PoolMax && !now.Before(p.hold):
		p.before = rate
		p.size++
		p.grew = true
	default:
		if p.settled == 0 || rate > p.settled {
			p.settled = rate
		}
	}
	return p.size
}

// nearFloor reports that the volume holding this runner's work is within
// poolFloorMargin of the disk's floor [DL-R45]. A runner that cannot tell
// says no.
func (r *Runner) nearFloor() bool {
	if r.SpaceAboveFloor == nil {
		return false
	}
	folder, _ := r.workFolder.Load().(string)
	if folder == "" {
		return false
	}
	above, ok := r.SpaceAboveFloor(folder)
	return ok && above < poolFloorMargin
}
