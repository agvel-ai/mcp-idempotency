package idempotency

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"crypto/rand"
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
)

func (s State) String() string {
	switch s {
	case Acquired:
		return "acquired"
	case InFlight:
		return "in-flight"
	case Done:
		return "done"
	}
	return "invalid"
}

// Record is what [Store.Acquire] reports about a key.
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
	// Fence, for Acquired, grows with every acquisition made through the
	// store. A holder passes it to the resource it writes to, which
	// rejects a write carrying a fence lower than one it has already
	// seen for the same key. That is what stops a paused holder whose
	// lease lapsed from acting after its successor did. A store that
	// loses its data starts again from a low fence.
	Fence uint64
	// TakenOver, for Acquired, reports that the key was held by a caller
	// whose lease lapsed before it finished. That caller may have acted.
	TakenOver bool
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
// not keep it in a column type that alters or refuses some of them. A write
// that returns an error should not have taken effect: the caller tries again
// and would be told [ErrNotHolder].
//
// A lease is how long a holder may go without renewing before another
// caller may take the key over. A holder keeps the key past its lease until
// someone takes it over: Extend and Complete succeed for the current token.
type Store interface {
	// Acquire returns Acquired with a new token and fence if the key is
	// free, or if its holder's lease lapsed and fingerprint matches
	// (TakenOver). It returns InFlight while a lease is live and Done once
	// a result is stored. It stores fingerprint only when the key is new.
	Acquire(ctx context.Context, key, fingerprint string, lease time.Duration) (Record, error)
	// Extend renews the holder's lease.
	Extend(ctx context.Context, key, token string, lease time.Duration) error
	// Complete stores result for replay for ttl and ends the hold.
	Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error
	// Release ends the hold and forgets the key, so the next call runs.
	Release(ctx context.Context, key, token string) error
}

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
	// LapsedRetention is how long a key whose holder vanished is kept
	// after its lease lapsed, so a late retry still learns that the
	// outcome is unknown instead of running again. Zero means 24 hours.
	LapsedRetention time.Duration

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

// forgetAt is when a record may be dropped.
func (s *MemoryStore) forgetAt(r *memRecord) time.Time {
	if r.done {
		return r.until
	}
	ret := s.LapsedRetention
	if ret <= 0 {
		ret = 24 * time.Hour
	}
	return r.until.Add(ret)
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
		if at := s.forgetAt(e.rec); now.Before(at) {
			heap.Push(&s.exp, expiry{at: at, key: e.key, rec: e.rec})
			continue
		}
		if !e.rec.done {
			close(e.rec.waitc)
		}
		delete(s.records, e.key)
	}
}

// Acquire implements [Store].
func (s *MemoryStore) Acquire(_ context.Context, key, fingerprint string, lease time.Duration) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.expireLocked(now)
	r := s.records[key]
	if r != nil && r.done && !now.Before(r.until) {
		delete(s.records, key) // past its replay window
		r = nil
	}
	if r != nil && r.done {
		return Record{State: Done, Fingerprint: r.fingerprint, Result: r.result}, nil
	}
	if r != nil && (now.Before(r.until) || r.fingerprint != fingerprint) {
		// Live, or lapsed but for another call: only a retry of the same
		// call may take a lapsed key over.
		return Record{State: InFlight, Fingerprint: r.fingerprint}, nil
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
		waitc:       make(chan struct{}),
	}
	if s.records == nil {
		s.records = map[string]*memRecord{}
	}
	s.records[key] = nr
	heap.Push(&s.exp, expiry{at: s.forgetAt(nr), key: key, rec: nr})
	return Record{State: Acquired, Fingerprint: fingerprint, Token: nr.token, Fence: nr.fence, TakenOver: r != nil}, nil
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
	r.until = s.now().Add(lease)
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
	r.until = s.now().Add(ttl)
	close(r.waitc)
	// The heap entry still carries the older lapse time; push the
	// replay deadline if it comes first.
	heap.Push(&s.exp, expiry{at: r.until, key: key, rec: r})
	return nil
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
