package idempotency

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func (s *MemoryStore) setClock(now func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clock = now
}

func TestMemoryStoreZeroValue(t *testing.T) {
	s := &MemoryStore{MaxEntries: 1}
	if r, err := s.Acquire(t.Context(), "a", "fp", time.Minute, time.Hour); err != nil || r.State != Acquired {
		t.Fatalf("record %+v, err %v", r, err)
	}
	if _, err := s.Acquire(t.Context(), "b", "fp", time.Minute, time.Hour); !errors.Is(err, ErrStoreFull) {
		t.Fatalf("err %v, want ErrStoreFull", err)
	}
}

func TestMemoryStoreLifecycle(t *testing.T) {
	s := NewMemoryStore()
	ctx := t.Context()
	r, _ := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
	if r.State != Acquired || r.Token == "" {
		t.Fatalf("first acquire: %+v", r)
	}
	if r2, _ := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour); r2.State != InFlight || r2.Token != "" {
		t.Fatalf("second acquire: %+v", r2)
	}
	ch := s.Wait("k")
	if err := s.Extend(ctx, "k", "wrong", time.Minute); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("extend with wrong token: %v", err)
	}
	if err := s.Complete(ctx, "k", r.Token, []byte(`{"ok":true}`), time.Hour); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	default:
		t.Fatal("waiters not woken on complete")
	}
	r3, _ := s.Acquire(ctx, "k", "other", time.Minute, time.Hour)
	if r3.State != Done || string(r3.Result) != `{"ok":true}` || r3.Fingerprint != "fp" {
		t.Fatalf("after complete: %+v", r3)
	}
	if err := s.Release(ctx, "k", r.Token); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("release after complete: %v", err)
	}
}

func TestMemoryStoreRelease(t *testing.T) {
	s := NewMemoryStore()
	ctx := t.Context()
	r, _ := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
	ch := s.Wait("k")
	if err := s.Release(ctx, "k", r.Token); err != nil {
		t.Fatal(err)
	}
	<-ch
	if s.Len() != 0 {
		t.Fatal("record kept after release")
	}
	if r2, _ := s.Acquire(ctx, "k", "fp2", time.Minute, time.Hour); r2.State != Acquired || r2.TakenOver {
		t.Fatalf("reacquire: %+v", r2)
	}
}

func TestMemoryStoreTakeover(t *testing.T) {
	s := NewMemoryStore()
	now := time.Unix(0, 0)
	s.setClock(func() time.Time { return now })
	ctx := t.Context()
	old, _ := s.Acquire(ctx, "k", "fp", time.Second, time.Hour)
	ch := s.Wait("k")
	now = now.Add(2 * time.Second)
	r, _ := s.Acquire(ctx, "k", "fp", time.Second, time.Hour)
	if r.State != Acquired || !r.TakenOver {
		t.Fatalf("%+v", r)
	}
	<-ch
	if err := s.Complete(ctx, "k", old.Token, nil, time.Hour); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("old holder completed: %v", err)
	}
	if err := s.Complete(ctx, "k", r.Token, []byte(`{}`), time.Hour); err != nil {
		t.Fatal(err)
	}
}

func TestMemoryStoreSweep(t *testing.T) {
	s := NewMemoryStore()
	now := time.Unix(0, 0)
	s.setClock(func() time.Time { return now })
	ctx := t.Context()
	for _, k := range []string{"a", "b", "c"} {
		r, _ := s.Acquire(ctx, k, "fp", time.Minute, time.Hour)
		s.Complete(ctx, k, r.Token, nil, time.Minute)
	}
	now = now.Add(2 * time.Minute)
	s.Acquire(ctx, "d", "fp", time.Minute, time.Hour)
	if s.Len() != 1 {
		t.Fatalf("len %d after sweep, want 1", s.Len())
	}
}

func TestMemoryStoreOneWinner(t *testing.T) {
	s := NewMemoryStore()
	var won atomic.Int64
	var wg sync.WaitGroup
	for range 64 {
		wg.Go(func() {
			if r, _ := s.Acquire(t.Context(), "k", "fp", time.Minute, time.Hour); r.State == Acquired {
				won.Add(1)
			}
		})
	}
	wg.Wait()
	if won.Load() != 1 {
		t.Fatalf("%d winners", won.Load())
	}
}
