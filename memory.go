package idempotency

import (
	"bytes"
	"cmp"
	"container/heap"
	"context"
	"strconv"
	"sync"
	"time"
)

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
	key         string
	fingerprint string
	fence       uint64
	until       time.Time // lease end while held, replay end once done
	forget      time.Time // when the record may be dropped
	pos         int       // in the heap
	result      []byte
	done        bool
	waitc       chan struct{} // nil until someone waits
}

// token is what the holder of the key shows. No two holds have the same fence.
func (r *memRecord) token() string { return strconv.FormatUint(r.fence, 10) }

// wake tells those who wait for the key to look again.
func (r *memRecord) wake() {
	if r.waitc != nil {
		close(r.waitc)
		r.waitc = nil
	}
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

// expireLocked drops records whose time is up.
func (s *MemoryStore) expireLocked(now time.Time) {
	for len(s.exp) > 0 && !now.Before(s.exp[0].forget) {
		s.dropLocked(s.exp[0])
	}
}

func (s *MemoryStore) dropLocked(r *memRecord) {
	heap.Remove(&s.exp, r.pos)
	delete(s.records, r.key)
	r.wake()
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
		s.dropLocked(r)
	}
	s.fence++
	nr := &memRecord{
		key:         key,
		fingerprint: fingerprint,
		fence:       s.fence,
		until:       now.Add(lease),
		forget:      now.Add(lease).Add(keep),
	}
	if s.records == nil {
		s.records = map[string]*memRecord{}
	}
	s.records[key] = nr
	heap.Push(&s.exp, nr)
	rec := Record{State: Acquired, Fingerprint: fingerprint, Token: nr.token(), Fence: nr.fence, Now: now}
	if r != nil {
		rec.TakenOver, rec.Vanished = true, r.fence
	}
	return rec, nil
}

func (s *MemoryStore) held(key, token string) (*memRecord, error) {
	r := s.records[key]
	if r == nil || r.done || r.token() != token {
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
	heap.Fix(&s.exp, r.pos)
	if lease <= 0 {
		r.wake() // one of those who wait can take over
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
	r.result = bytes.Clone(result)
	r.until = s.now().Add(ttl)
	r.forget = r.until
	heap.Fix(&s.exp, r.pos)
	r.wake()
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
	s.dropLocked(r)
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
	if result == nil {
		s.dropLocked(r)
		return nil
	}
	r.done = true
	r.result, r.until = bytes.Clone(result), r.forget
	r.wake()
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
	if r.waitc == nil {
		r.waitc = make(chan struct{})
	}
	return r.waitc
}

// expiryHeap has the record to be dropped next on top.
type expiryHeap []*memRecord

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].forget.Before(h[j].forget) }
func (h expiryHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].pos, h[j].pos = i, j
}

func (h *expiryHeap) Push(x any) {
	r := x.(*memRecord)
	r.pos = len(*h)
	*h = append(*h, r)
}

func (h *expiryHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	old[len(old)-1] = nil // or it would live on
	*h = old[:len(old)-1]
	return x
}
