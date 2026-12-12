package idempotency

import (
	"context"
	"crypto/rand"
	"encoding/hex"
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
	// Done: a result is stored for the key.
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
	return "unknown"
}

// Record is what [Store.Acquire] reports about a key.
type Record struct {
	State State
	// Fingerprint is the fingerprint stored with the key. For Acquired it
	// is the caller's own.
	Fingerprint string
	// Result is the stored result, set when State is Done.
	Result []byte
	// Token identifies the holder; pass it to Extend, Complete and Release.
	// Set when State is Acquired.
	Token string
	// TakenOver is set with Acquired when the key was held by an earlier
	// holder whose lease ran out without a result.
	TakenOver bool
}

// ErrNotHolder is returned by Extend, Complete and Release when token no
// longer holds the key, because its lease ran out and another caller took
// the key over.
var ErrNotHolder = errors.New("idempotency: lease lost to another holder")

// Store keeps idempotency records. Implementations must make Acquire atomic
// per key: of two concurrent callers, exactly one sees Acquired.
//
// A record moves from held (under a lease) to done (under a TTL). A held
// record whose lease has passed counts as free, and the next Acquire takes it
// over. A done record whose TTL has passed counts as absent.
type Store interface {
	// Acquire claims key for a call with fingerprint, or reports who has it.
	Acquire(ctx context.Context, key, fingerprint string, lease time.Duration) (Record, error)
	// Extend renews the lease held by token.
	Extend(ctx context.Context, key, token string, lease time.Duration) error
	// Complete stores result for key and releases the lease held by token.
	Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error
	// Release frees key without a result, so the next call runs again.
	Release(ctx context.Context, key, token string) error
}

// Waiter is an optional interface for stores that can signal when a key
// stops being in flight. Without it, [Dedupe] polls.
type Waiter interface {
	// Wait returns a channel that is closed once key is no longer in
	// flight, or nil if it is not in flight now.
	Wait(key string) <-chan struct{}
}

// MemoryStore is an in-process [Store] and [Waiter]. It is right for a
// single server process; for several replicas, implement Store on a shared
// database with a conditional write.
type MemoryStore struct {
	mu      sync.Mutex
	records map[string]*memRecord
	now     func() time.Time
	sweepAt time.Time
}

type memRecord struct {
	fingerprint string
	token       string // "" once done
	until       time.Time
	result      []byte
	done        bool
	waitc       chan struct{} // closed when the hold ends
}

// NewMemoryStore returns an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{records: map[string]*memRecord{}, now: time.Now}
}

// SetClock replaces time.Now, for tests.
func (s *MemoryStore) SetClock(now func() time.Time) {
	s.mu.Lock()
	s.now = now
	s.mu.Unlock()
}

// Len returns the number of records, live or expired but not yet swept.
func (s *MemoryStore) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.records)
}

func newToken() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("idempotency: crypto/rand: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}

// Acquire implements [Store].
func (s *MemoryStore) Acquire(_ context.Context, key, fingerprint string, lease time.Duration) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.now()
	s.sweepLocked(now)
	r := s.records[key]
	takenOver := false
	if r != nil && now.Before(r.until) {
		if r.done {
			return Record{State: Done, Fingerprint: r.fingerprint, Result: r.result}, nil
		}
		return Record{State: InFlight, Fingerprint: r.fingerprint}, nil
	}
	if r != nil && !r.done {
		takenOver = true
		// Wake waiters of the dead holder; they will find the new one.
		close(r.waitc)
	}
	tok := newToken()
	s.records[key] = &memRecord{
		fingerprint: fingerprint,
		token:       tok,
		until:       now.Add(lease),
		waitc:       make(chan struct{}),
	}
	return Record{State: Acquired, Fingerprint: fingerprint, Token: tok, TakenOver: takenOver}, nil
}

func (s *MemoryStore) held(key, token string) (*memRecord, error) {
	r := s.records[key]
	if r == nil || r.done || r.token != token || !s.now().Before(r.until) {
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
	r.result = append([]byte(nil), result...)
	r.until = s.now().Add(ttl)
	close(r.waitc)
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

// sweepLocked drops expired done records, at most once a second, so the map
// does not grow without bound.
func (s *MemoryStore) sweepLocked(now time.Time) {
	if now.Before(s.sweepAt) {
		return
	}
	s.sweepAt = now.Add(time.Second)
	for k, r := range s.records {
		if r.done && !now.Before(r.until) {
			delete(s.records, k)
		}
	}
}
