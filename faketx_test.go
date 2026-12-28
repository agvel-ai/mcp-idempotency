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
	writes map[string]int // committed, by who wrote

	// commitFails, if set, decides what a commit answers. applied says
	// whether it takes effect all the same.
	commitFails func() (applied bool, err error)
}

type fakeTx struct {
	s       *fakeTxStore
	key, fp string
	rec     Record
	keep    time.Duration
	pending map[string]int
	over    bool
}

func newFakeTxStore() *fakeTxStore {
	return &fakeTxStore{MemoryStore: NewMemoryStore(), open: map[string]*fakeTx{}, writes: map[string]int{}}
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
	default:
		return rec, nil, nil
	}
	tx := &fakeTx{s: s, key: key, fp: fp, rec: rec, keep: keep, pending: map[string]int{}}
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
func (s *fakeTxStore) write(key, who string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tx := s.open[key]; tx != nil {
		tx.pending[who]++
	}
}

func (s *fakeTxStore) committed() (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.writes {
		n += w
	}
	return n
}

// commitItself is a tool that commits its transaction, against the rules.
func (s *fakeTxStore) commitItself(ctx context.Context, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx := s.open[key]
	s.MemoryStore.Acquire(ctx, key, tx.fp, 0, tx.keep)
	tx.apply()
	tx.end()
}

func (tx *fakeTx) SQL() *sql.Tx { return new(sql.Tx) }

func (tx *fakeTx) Undo(context.Context) error {
	tx.s.mu.Lock()
	defer tx.s.mu.Unlock()
	clear(tx.pending)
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
	tx.apply()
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

func (tx *fakeTx) apply() {
	for who, n := range tx.pending {
		tx.s.writes[who] += n
	}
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
	if tx.over {
		return sql.ErrTxDone
	}
	tx.end()
	return nil
}
