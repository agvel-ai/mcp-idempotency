package idempotency

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMemoryStoreLifecycle(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	r, _ := s.Acquire(ctx, "k", "fp", time.Minute)
	if r.State != Acquired || r.Token == "" {
		t.Fatalf("first acquire: %+v", r)
	}
	if r2, _ := s.Acquire(ctx, "k", "fp", time.Minute); r2.State != InFlight || r2.Token != "" {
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
	r3, _ := s.Acquire(ctx, "k", "other", time.Minute)
	if r3.State != Done || string(r3.Result) != `{"ok":true}` || r3.Fingerprint != "fp" {
		t.Fatalf("after complete: %+v", r3)
	}
	if err := s.Release(ctx, "k", r.Token); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("release after complete: %v", err)
	}
}

func TestMemoryStoreRelease(t *testing.T) {
	s := NewMemoryStore()
	ctx := context.Background()
	r, _ := s.Acquire(ctx, "k", "fp", time.Minute)
	ch := s.Wait("k")
	if err := s.Release(ctx, "k", r.Token); err != nil {
		t.Fatal(err)
	}
	<-ch
	if s.Len() != 0 {
		t.Fatal("record kept after release")
	}
	if r2, _ := s.Acquire(ctx, "k", "fp2", time.Minute); r2.State != Acquired || r2.TakenOver {
		t.Fatalf("reacquire: %+v", r2)
	}
}

func TestMemoryStoreTakeover(t *testing.T) {
	s := NewMemoryStore()
	now := time.Unix(0, 0)
	s.SetClock(func() time.Time { return now })
	ctx := context.Background()
	old, _ := s.Acquire(ctx, "k", "fp", time.Second)
	ch := s.Wait("k")
	now = now.Add(2 * time.Second)
	r, _ := s.Acquire(ctx, "k", "fp", time.Second)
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
	s.SetClock(func() time.Time { return now })
	ctx := context.Background()
	for _, k := range []string{"a", "b", "c"} {
		r, _ := s.Acquire(ctx, k, "fp", time.Minute)
		s.Complete(ctx, k, r.Token, nil, time.Minute)
	}
	now = now.Add(2 * time.Minute)
	s.Acquire(ctx, "d", "fp", time.Minute)
	if s.Len() != 1 {
		t.Fatalf("len %d after sweep, want 1", s.Len())
	}
}

func TestMemoryStoreOneWinner(t *testing.T) {
	s := NewMemoryStore()
	var won atomic.Int64
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r, _ := s.Acquire(context.Background(), "k", "fp", time.Minute); r.State == Acquired {
				won.Add(1)
			}
		}()
	}
	wg.Wait()
	if won.Load() != 1 {
		t.Fatalf("%d winners", won.Load())
	}
}
