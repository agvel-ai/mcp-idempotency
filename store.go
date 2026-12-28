package idempotency

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"sync"
	"time"
)

// State is the state of a key in a [Store].
type State int

const (
	// Acquired: the caller now holds the key and must run the call, then
	// Complete or Release it.
	Acquired State = iota + 1
	// InFlight: another caller holds the key under a live lease.
	InFlight
	// Done: the call finished; Record.Result holds what to replay.
	Done
	// Lapsed: the key's holder let its lease run out. Acquire takes such a
	// key over, and returns this only if the fingerprint differs.
	Lapsed
	// Free: there is no record of the key. Only Lookup returns it.
	Free
)

func (s State) String() string {
	switch s {
	case Acquired:
		return "acquired"
	case InFlight:
		return "in-flight"
	case Done:
		return "done"
	case Lapsed:
		return "lapsed"
	case Free:
		return "free"
	}
	return "invalid"
}

// Record is what a [Store] reports about a key.
type Record struct {
	State State
	// Fingerprint is the fingerprint stored with the key, which the
	// server compares with the incoming call's.
	Fingerprint string
	// Result is the stored result, for Done.
	Result []byte
	// Token identifies this holder, for Acquired. Extend, Complete and
	// Release take it.
	Token string
	// Fence is the number of the acquisition that made the record, for
	// Acquired and from Lookup. It grows with every acquisition made through
	// the store. A holder passes it to the resource it writes to, which
	// rejects a write carrying a fence lower than one it has already
	// seen for the same key. That is what stops a paused holder whose
	// lease lapsed from acting after its successor did. A store that
	// loses its data starts again from a low fence.
	Fence uint64
	// TakenOver, for Acquired, reports that the key was held by a caller
	// whose lease lapsed before it finished. That caller may have acted.
	TakenOver bool
	// Vanished, if TakenOver, is the fence of that caller.
	Vanished uint64
	// Now, for Acquired, is the store's own time of the acquisition, by the
	// clock it forgets keys by.
	Now time.Time
}

// ErrNotHolder is returned by Extend, Complete and Release when the token no
// longer holds the key: another caller took it over, or it was completed or
// released already.
var ErrNotHolder = errors.New("idempotency: not the holder of this key")

// ErrStoreFull is returned by Acquire when a store cannot take another key.
// Nothing ran, so the call is safe to retry later.
var ErrStoreFull = errors.New("idempotency: store is full")

// Store keeps one record per key. Implementations must be linearizable per
// key, and every replica of a server must share one store: a retry that
// lands on a replica with a different store runs the call again. The
// storetest package checks an implementation against these rules.
//
// A key holds bytes a client chose, a zero byte included, so a store must
// not keep it in a column type that alters or refuses some of them. If the
// answer to a write is lost, a store should find out what became of it, above
// all for Acquire: a key held by nobody who knows of it looks like that of a
// call that vanished.
//
// A lease is how long a holder may go without renewing before another
// caller may take the key over. A holder keeps the key past its lease until
// someone takes it over: Extend and Complete succeed for the current token.
type Store interface {
	// Acquire returns Acquired with a new token and fence if the key is
	// free, or if its holder's lease lapsed and fingerprint is the stored one
	// (TakenOver). It returns InFlight while a lease is live, Lapsed if it
	// is not but fingerprint differs, and Done once a result is stored.
	//
	// keep is how long to remember the key after its lease lapses, so that a
	// late retry still learns that the outcome is unknown.
	Acquire(ctx context.Context, key, fingerprint string, lease, keep time.Duration) (Record, error)
	// Extend renews the holder's lease.
	// A lease of zero ends it now, so the next Acquire takes the key over.
	Extend(ctx context.Context, key, token string, lease time.Duration) error
	// Complete stores result for replay for ttl and ends the hold.
	Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error
	// Release ends the hold and forgets the key, so the next call runs.
	Release(ctx context.Context, key, token string) error
	// Lookup reports the key's state and changes nothing. Free means that no
	// call holds the key either, not even in a transaction of a [TxStore].
	Lookup(ctx context.Context, key string) (Record, error)
	// Resolve makes result the outcome of a key, only if the key is still as
	// Lookup returned it in old, Done or Lapsed. The record is kept for as
	// long as it was going to be. A nil result forgets the key instead. It
	// returns ErrNotHolder if the key has changed since.
	Resolve(ctx context.Context, key string, old Record, result []byte) error
}

// TxStore is a [Store] in a SQL database that can also commit a call's record
// and its effect together. [Transactional] tools need one.
type TxStore interface {
	Store
	// Begin opens a transaction and claims the key inside it, as Acquire
	// does. Tx is nil unless the state is Acquired. The transaction outlives
	// ctx, which bounds only the wait for it. A holder that dies takes its
	// transaction, and with it the claim, along: no lease has to lapse.
	//
	// lease bounds how long a holder may stall with the transaction open,
	// if the database can tell. Commit keeps the result for keep.
	Begin(ctx context.Context, key, fingerprint string, lease, keep time.Duration) (Record, Tx, error)
}

// Tx is a claim on a key inside an open transaction. See [TxStore].
type Tx interface {
	// SQL is the transaction the tool writes through.
	SQL() *sql.Tx
	// Undo rolls back what the tool wrote and keeps the claim.
	Undo(ctx context.Context) error
	// Commit stores result and commits it with the tool's writes. It
	// returns ErrRolledBack if nothing was committed for certain, and
	// another error if that could not be found out.
	Commit(ctx context.Context, result []byte) error
	// Rollback undoes the tool's writes and the claim. It returns
	// [sql.ErrTxDone] if the transaction is over already: after Commit, or
	// because the tool ended it itself.
	Rollback() error
}

// ErrRolledBack is returned by [Tx.Commit] when neither the result nor the
// tool's writes were committed.
var ErrRolledBack = errors.New("idempotency: transaction rolled back")

// Waiter is an optional [Store] extension that lets duplicates wake as soon
// as the holder finishes, instead of polling.
type Waiter interface {
	// Wait returns a channel closed when the current hold on key ends, or
	// nil if no one holds it.
	Wait(key string) <-chan struct{}
}

// MemoryStore is a [Store] in process memory, for a single server process.
// The zero value is ready to use.
type MemoryStore struct {
	// MaxEntries bounds the number of keys kept, live or done. Acquire
	// returns [ErrStoreFull] past it. Zero means 1,000,000.
	MaxEntries int

	mu      sync.Mutex
	records map[string]*memRecord
	exp     expiryHeap
	clock   func() time.Time // nil: time.Now
	fence   uint64
}

type memRecord struct {
	fingerprint string
	token       string
	fence       uint64
	until       time.Time // lease end while held, replay end once done
	forget      time.Time // when the record may be dropped
	result      []byte
	done        bool
	waitc       chan struct{}
}

// NewMemoryStore returns an empty MemoryStore.
func NewMemoryStore() *MemoryStore { return new(MemoryStore) }

func (s *MemoryStore) now() time.Time {
	if s.clock != nil {
		return s.clock()
	}
	return time.Now()
}

// Len returns the number of keys kept, live or done.
func (s *MemoryStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.records)
}

// expireLocked drops records whose time is up. Each record has exactly one
// heap entry; one that was extended is pushed back with its new time, so the
// work is proportional to what expires.
func (s *MemoryStore) expireLocked(now time.Time) {
	for len(s.exp) > 0 && !now.Before(s.exp[0].at) {
		e := heap.Pop(&s.exp).(expiry)
		if s.records[e.key] != e.rec {
			continue // replaced or released
		}
		if now.Before(e.rec.forget) {
			heap.Push(&s.exp, expiry{at: e.rec.forget, key: e.key, rec: e.rec})
			continue
		}
		if !e.rec.done {
			close(e.rec.waitc)
		}
		delete(s.records, e.key)
	}
}

// Acquire implements [Store].
func (s *MemoryStore) Acquire(_ context.Context, key, fingerprint string, lease, keep time.Duration) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.expireLocked(now)
	r := s.records[key]
	if r != nil && r.done {
		return Record{State: Done, Fingerprint: r.fingerprint, Result: r.result}, nil
	}
	if r != nil && now.Before(r.until) {
		return Record{State: InFlight, Fingerprint: r.fingerprint}, nil
	}
	if r != nil && r.fingerprint != fingerprint {
		// Only a retry of the same call may take a lapsed key over.
		return Record{State: Lapsed, Fingerprint: r.fingerprint}, nil
	}
	if r == nil {
		if len(s.records) >= cmp.Or(max(s.MaxEntries, 0), 1_000_000) {
			return Record{}, ErrStoreFull
		}
	} else {
		close(r.waitc) // wake the old holder's waiters
	}
	s.fence++
	nr := &memRecord{
		fingerprint: fingerprint,
		token:       rand.Text(),
		fence:       s.fence,
		until:       now.Add(lease),
		forget:      now.Add(lease).Add(keep),
		waitc:       make(chan struct{}),
	}
	if s.records == nil {
		s.records = map[string]*memRecord{}
	}
	s.records[key] = nr
	heap.Push(&s.exp, expiry{at: nr.forget, key: key, rec: nr})
	rec := Record{State: Acquired, Fingerprint: fingerprint, Token: nr.token, Fence: nr.fence, Now: now}
	if r != nil {
		rec.TakenOver, rec.Vanished = true, r.fence
	}
	return rec, nil
}

func (s *MemoryStore) held(key, token string) (*memRecord, error) {
	r := s.records[key]
	if r == nil || r.done || r.token != token {
		return nil, ErrNotHolder
	}
	return r, nil
}

// Extend implements [Store].
func (s *MemoryStore) Extend(_ context.Context, key, token string, lease time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.held(key, token)
	if err != nil {
		return err
	}
	end := s.now().Add(lease)
	r.forget = r.forget.Add(end.Sub(r.until))
	r.until = end
	if lease <= 0 {
		close(r.waitc) // wake those who wait: one of them can take over
		r.waitc = make(chan struct{})
	}
	return nil
}

// Complete implements [Store].
func (s *MemoryStore) Complete(_ context.Context, key, token string, result []byte, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.held(key, token)
	if err != nil {
		return err
	}
	r.done = true
	r.token = ""
	r.result = bytes.Clone(result)
	close(r.waitc)
	s.keepUntilLocked(key, r, s.now().Add(ttl))
	return nil
}

func (s *MemoryStore) keepUntilLocked(key string, r *memRecord, end time.Time) {
	r.until, r.forget = end, end
	// The heap entry the record already has may be due later.
	heap.Push(&s.exp, expiry{at: end, key: key, rec: r})
}

// Release implements [Store].
func (s *MemoryStore) Release(_ context.Context, key, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, err := s.held(key, token)
	if err != nil {
		return err
	}
	delete(s.records, key)
	close(r.waitc)
	return nil
}

// Lookup implements [Store].
func (s *MemoryStore) Lookup(_ context.Context, key string) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.expireLocked(now)
	r := s.records[key]
	if r == nil {
		return Record{State: Free}, nil
	}
	rec := Record{State: InFlight, Fingerprint: r.fingerprint, Fence: r.fence}
	switch {
	case r.done:
		rec.State, rec.Result = Done, r.result
	case !now.Before(r.until):
		rec.State = Lapsed
	}
	return rec, nil
}

// Resolve implements [Store].
func (s *MemoryStore) Resolve(_ context.Context, key string, old Record, result []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.expireLocked(now)
	r := s.records[key]
	if r == nil || r.fence != old.Fence || r.done != (old.State == Done) ||
		!r.done && now.Before(r.until) || !bytes.Equal(r.result, old.Result) {
		return ErrNotHolder
	}
	if !r.done {
		close(r.waitc)
	}
	if result == nil {
		delete(s.records, key)
		return nil
	}
	r.done, r.token = true, ""
	r.result, r.until = bytes.Clone(result), r.forget
	return nil
}

// Wait implements [Waiter].
func (s *MemoryStore) Wait(key string) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.records[key]
	if r == nil || r.done {
		return nil
	}
	return r.waitc
}

type expiry struct {
	at  time.Time
	key string
	rec *memRecord
}

type expiryHeap []expiry

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h expiryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *expiryHeap) Push(x any)        { *h = append(*h, x.(expiry)) }
func (h *expiryHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}
