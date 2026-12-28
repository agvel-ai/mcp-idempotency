package idempotency

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"sync"
	"time"
)

// fakeTxStore adds transactions to a MemoryStore, for tests of what the
// middleware does with them. Tools write with write instead of through SQL.
type fakeTxStore struct {
	*MemoryStore
	mu     sync.Mutex
	open   map[string]*fakeTx
	writes int // committed

	// commitFails, if set, decides what a commit answers. applied says
	// whether it takes effect all the same.
	commitFails func() (applied bool, err error)
}

type fakeTx struct {
	s       *fakeTxStore
	key, fp string
	rec     Record
	keep    time.Duration
	pending int
	over    bool
	undone  bool
}

func newFakeTxStore() *fakeTxStore {
	return &fakeTxStore{MemoryStore: NewMemoryStore(), open: map[string]*fakeTx{}}
}

func (s *fakeTxStore) Begin(ctx context.Context, key, fp string, _, keep time.Duration) (Record, Tx, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.open[key] != nil {
		return Record{State: InFlight, Fingerprint: fp}, nil, nil
	}
	rec, err := s.MemoryStore.Lookup(ctx, key)
	switch {
	case err != nil:
		return Record{}, nil, err
	case rec.State == Free:
		rec = Record{State: Acquired, Fingerprint: fp, Fence: 1, Now: s.now()}
	case rec.State == Lapsed && rec.Fingerprint == fp:
		rec = Record{State: Acquired, Fingerprint: fp, Fence: rec.Fence + 1, TakenOver: true, Vanished: rec.Fence, Now: s.now()}
	case rec.State == Lapsed:
		rec.State = InFlight
		fallthrough
	default:
		return rec, nil, nil
	}
	tx := &fakeTx{s: s, key: key, fp: fp, rec: rec, keep: keep}
	s.open[key] = tx
	return rec, tx, nil
}

func (s *fakeTxStore) Lookup(ctx context.Context, key string) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.open[key] != nil {
		return Record{State: InFlight}, nil
	}
	return s.MemoryStore.Lookup(ctx, key)
}

// write is what a tool does in the transaction that holds key.
func (s *fakeTxStore) write(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tx := s.open[key]; tx != nil {
		tx.pending++
	}
}

func (s *fakeTxStore) committed() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writes
}

func (tx *fakeTx) SQL() *sql.Tx { return new(sql.Tx) }

func (tx *fakeTx) Undo(context.Context) error {
	tx.s.mu.Lock()
	defer tx.s.mu.Unlock()
	tx.pending, tx.undone = 0, true
	return nil
}

func (tx *fakeTx) Commit(ctx context.Context, result []byte) error {
	tx.s.mu.Lock()
	defer tx.s.mu.Unlock()
	if tx.over {
		return ErrRolledBack
	}
	applied, answer := true, error(nil)
	if tx.s.commitFails != nil {
		applied, answer = tx.s.commitFails()
	}
	tx.end()
	if !applied {
		return cmpErr(answer, ErrRolledBack)
	}
	tx.s.writes += tx.pending
	r, err := tx.s.MemoryStore.Acquire(ctx, tx.key, tx.fp, time.Hour, tx.keep)
	if err == nil && r.State == Acquired {
		err = tx.s.MemoryStore.Complete(ctx, tx.key, r.Token, bytes.Clone(result), tx.keep)
	}
	return errors.Join(err, answer)
}

func cmpErr(err, otherwise error) error {
	if err != nil {
		return err
	}
	return otherwise
}

func (tx *fakeTx) end() {
	tx.over = true
	if tx.s.open[tx.key] == tx {
		delete(tx.s.open, tx.key)
	}
}

func (tx *fakeTx) Rollback() error {
	tx.s.mu.Lock()
	defer tx.s.mu.Unlock()
	tx.end()
	return nil
}
