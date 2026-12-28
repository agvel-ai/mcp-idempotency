package sqlitestore

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
)

// change is part of a transaction that holds the write lock. Waiting for that can
// take a while, so now is read once it is held. ctx is not the caller's: others
// share the transaction.
type change func(ctx context.Context, tx *sql.Tx, now time.Time) error

// writer makes the changes of all callers. SQLite has one writer at a time, and a
// transaction costs far more than a change in it, so those that wait for their
// turn at the same moment go into one.
type writer struct {
	db   *sql.DB
	jobs chan *job
	ctx  context.Context // ends when the store is closed
	quit context.CancelFunc
	gone chan struct{}
}

type job struct {
	do change
	// taken is set by the writer when it begins, or by a caller that gives up
	// before that, which means that it never will.
	taken atomic.Bool
	over  chan struct{}
	err   error
}

// maxBatch bounds how long the first in a transaction waits for the last.
const maxBatch = 64

var errClosed = errors.New("the store is closed")

func newWriter(db *sql.DB) *writer {
	w := &writer{db: db, jobs: make(chan *job), gone: make(chan struct{})}
	w.ctx, w.quit = context.WithCancel(context.Background())
	go w.run()
	return w
}

func (w *writer) close() {
	w.quit()
	<-w.gone
}

func (w *writer) do(ctx context.Context, do change) error {
	j := &job{do: do, over: make(chan struct{})}
	select {
	case w.jobs <- j:
	case <-ctx.Done():
		return ctx.Err()
	case <-w.ctx.Done():
		return errClosed
	}
	select {
	case <-j.over:
		return j.err
	case <-ctx.Done():
		if j.taken.CompareAndSwap(false, true) {
			return ctx.Err()
		}
		<-j.over // it is being made, and may last
		return j.err
	}
}

func (w *writer) run() {
	defer close(w.gone)
	var batch []*job
	for {
		select {
		case <-w.ctx.Done():
			return
		case j := <-w.jobs:
			batch = w.transact(append(batch[:0], j))
			clear(batch)
		}
	}
}

// transact makes the changes of batch, and those that join it, in one transaction.
func (w *writer) transact(batch []*job) []*job {
	tx, err := w.db.BeginTx(w.ctx, nil)
	for more := err == nil; more && len(batch) < maxBatch; {
		select {
		case j := <-w.jobs:
			batch = append(batch, j)
		default:
			more = false
		}
	}
	mine := batch[:0]
	for _, j := range batch {
		if j.taken.CompareAndSwap(false, true) {
			mine = append(mine, j)
		}
	}
	if err != nil {
		finish(mine, err)
		return batch
	}
	if err = w.apply(tx, mine); err == nil || len(mine) == 1 {
		finish(mine, err)
		return batch
	}
	// Whatever is wrong may be wrong with one of them only, such as a result
	// too large for what is left of the disk.
	err = nil
	for i := range mine {
		one := mine[i : i+1]
		if err == nil {
			tx, err = w.db.BeginTx(w.ctx, nil)
		}
		if err != nil {
			finish(one, err)
			continue
		}
		finish(one, w.apply(tx, one))
	}
	return batch
}

// apply makes the changes of jobs in tx and ends it. An error means that none was
// made.
func (w *writer) apply(tx *sql.Tx, jobs []*job) error {
	now := time.Now()
	for _, j := range jobs {
		// A change that finds its key in other hands has changed nothing. Any
		// other error, even one that wraps this one, may leave it half made.
		if j.err = j.do(w.ctx, tx, now); j.err != nil && j.err != idempotency.ErrNotHolder {
			tx.Rollback()
			return j.err
		}
	}
	return tx.Commit()
}

func finish(jobs []*job, err error) {
	for _, j := range jobs {
		if err != nil {
			j.err = err
		}
		close(j.over)
	}
}
