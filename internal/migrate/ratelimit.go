package migrate

import (
	"context"
	"sync"
	"time"
)

// pollInterval is how long wait sleeps between checking whether the bucket has
// refilled. It only matters for real wall-clock waits; tests inject a clock that
// jumps forward on its own, so they exit the loop in a handful of iterations
// regardless of this constant.
const pollInterval = 2 * time.Millisecond

// limiter is a token bucket for RU pacing. It is refilled continuously from elapsed
// wall-clock time — read through an injectable clock so tests are deterministic — and
// debited after each response's actual charge is known, since Cosmos only tells you
// the cost after the fact. wait blocks a caller while the bucket is overdrawn, which
// is what "workers block when overdrawn" means in practice: nobody is charged ahead
// of time, but an overdrawn bucket throttles the next request.
type limiter struct {
	mu     sync.Mutex
	max    float64 // RU/s budget; <= 0 means unlimited
	budget float64
	last   time.Time
	now    func() time.Time
}

func newLimiter(maxRUPerSec float64, now func() time.Time) *limiter {
	if now == nil {
		now = time.Now
	}
	return &limiter{max: maxRUPerSec, now: now}
}

// debit records RU actually spent. The bucket is allowed to go negative; wait then
// blocks future callers until it has refilled past zero.
func (l *limiter) debit(ru float64) {
	if l.max <= 0 || ru == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.refillLocked()
	l.budget -= ru
}

// wait blocks while the bucket is overdrawn.
func (l *limiter) wait(ctx context.Context) error {
	if l.max <= 0 {
		return nil
	}
	for {
		l.mu.Lock()
		l.refillLocked()
		overdrawn := l.budget < 0
		l.mu.Unlock()
		if !overdrawn {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

// refillLocked must be called with mu held.
func (l *limiter) refillLocked() {
	now := l.now()
	if l.last.IsZero() {
		l.last = now
		l.budget = l.max
		return
	}
	if elapsed := now.Sub(l.last).Seconds(); elapsed > 0 {
		l.budget += elapsed * l.max
		if l.budget > l.max {
			l.budget = l.max
		}
		l.last = now
	}
}
