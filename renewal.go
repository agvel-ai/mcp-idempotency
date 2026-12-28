package idempotency

import (
	"context"
	"errors"
	"sync"
	"time"
)

// renewal keeps a lease alive until stop is called, so that a slow handler is
// not mistaken for a dead one. If the key is taken over anyway (the process
// stalled past the lease), or may have been (the store cannot be reached), it
// cancels the handler, unless a call that takes the key will not run the tool.
//
// A call that ends before its lease needs renewing costs a timer and no
// goroutine.
type renewal struct {
	c      *call
	ctx    context.Context
	token  string
	held   time.Time // the lease was last renewed then or later
	period time.Duration
	cancel context.CancelCauseFunc // of the handler

	mu      sync.Mutex
	timer   *time.Timer
	stopped bool
	busy    chan struct{} // closed when the latest renewal is over
}

func (r *renewal) start() {
	r.period = max(r.c.opts.Lease/3, time.Millisecond)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.timer = time.AfterFunc(r.period, r.renew)
}

// stop waits for a renewal under way.
func (r *renewal) stop() {
	r.mu.Lock()
	r.stopped = true
	r.timer.Stop()
	busy := r.busy
	r.mu.Unlock()
	if busy != nil {
		<-busy
	}
}

func (r *renewal) renew() {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	over := make(chan struct{})
	defer close(over)
	r.busy = over
	r.mu.Unlock()

	c, began := r.c, time.Now()
	// Give up on the store no later than the lease ends.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), max(c.opts.Lease-elapsed(r.held), r.period))
	err := c.store.Extend(ctx, c.storeKey, r.token, c.opts.Lease)
	cancel()
	lost := errors.Is(err, ErrNotHolder)
	if err == nil {
		r.held = began
	}
	if !c.runsOnce() && (lost || elapsed(r.held) >= c.opts.Lease) {
		r.cancel(ErrLeaseLost)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !lost && !r.stopped {
		r.timer.Reset(max(r.period-time.Since(began), 0))
	}
}

// elapsed is the time since t, by whichever of the two clocks says more: the
// monotonic one stands still while the machine sleeps.
func elapsed(t time.Time) time.Duration {
	now := time.Now()
	return max(now.Sub(t), now.Round(0).Sub(t.Round(0)))
}
