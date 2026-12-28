// Package onesync lets callers who wait for the disk at the same moment share
// one sync.
package onesync

import (
	"fmt"
	"sync"
	"time"
)

// Group runs Sync for its callers, one sync at a time.
type Group struct {
	// Sync makes last all that was written before it was called.
	Sync func() error

	turn sync.Mutex // held while syncing, and guards the next two
	took time.Duration
	many bool // the last sync served more than one caller

	mu   sync.Mutex // guards what follows
	next *round     // the next sync, if someone waits for it already
	err  error      // of the first sync that failed, or that of Stop
}

// round is one sync and those who wait for it.
type round struct {
	over chan struct{}
	n    int // how many wait, once no more can join
	err  error
}

// Wait returns once a sync that began after the call is over. After one has
// failed, all do.
func (g *Group) Wait() error {
	g.mu.Lock()
	r := g.next
	if r != nil {
		r.n++
		g.mu.Unlock()
		<-r.over
		return r.err
	}
	r = &round{over: make(chan struct{}), n: 1}
	g.next = r
	g.mu.Unlock()

	g.turn.Lock() // more join in the meantime
	defer g.turn.Unlock()
	if pause := g.took / 6; g.many && pause > 100*time.Microsecond {
		// Those the last sync let go are about to write again. Without this
		// pause they would miss this sync, and wait for the rest of it too. On a
		// disk that takes 4 ms, 16 callers then get a third less done.
		time.Sleep(pause)
	}
	g.mu.Lock()
	g.next = nil // whoever comes now may have written too late for this sync
	err := g.err
	g.mu.Unlock()
	if err == nil {
		began := time.Now()
		err = g.Sync()
		g.took = time.Since(began)
		g.many = r.n > 1
	}
	if err != nil {
		// The system may have dropped what it could not write, and the next
		// sync would not say so. Nothing here can be relied on any more.
		g.fail(fmt.Errorf("the disk has failed before: %w", err))
	}
	r.err = err
	close(r.over)
	return err
}

func (g *Group) fail(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.err == nil {
		g.err = err
	}
}

// Failed returns an error if a sync has failed, or that of Stop.
func (g *Group) Failed() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.err
}

// Stop waits for the sync that runs, and calls clean before another begins. With an
// error, none does.
func (g *Group) Stop(err error, clean func()) {
	g.turn.Lock()
	defer g.turn.Unlock()
	if err != nil {
		g.fail(err)
	}
	clean()
}
