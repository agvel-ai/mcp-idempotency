// Package storetest checks an [idempotency.Store] implementation against the
// rules the middleware relies on. Call [Run] from a test in your package:
//
//	func TestMyStore(t *testing.T) {
//		storetest.Run(t, func(t *testing.T) idempotency.Store { return newTestStore(t) })
//	}
//
// The checks use real time with leases of tens of milliseconds, so a store
// whose clock lags the test's by more than that will fail them.
package storetest

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
)

const (
	lease = 60 * time.Millisecond
	ttl   = time.Hour
)

// Run runs every check, each on a fresh store from newStore.
func Run(t *testing.T, newStore func(t *testing.T) idempotency.Store) {
	checks := []struct {
		name string
		fn   func(*testing.T, idempotency.Store)
	}{
		{"AcquireNewKey", acquireNew},
		{"DuplicateWhileHeld", duplicateWhileHeld},
		{"CompleteThenReplay", completeThenReplay},
		{"ReleaseFreesKey", releaseFreesKey},
		{"TakeoverAfterLapse", takeoverAfterLapse},
		{"NoTakeoverForOtherCall", noTakeoverForOtherCall},
		{"HolderKeepsKeyPastLease", holderKeepsKeyPastLease},
		{"WrongTokenRefused", wrongTokenRefused},
		{"FencesGrow", fencesGrow},
		{"OneWinnerUnderContention", oneWinner},
		{"ResultExpiresAfterTTL", resultExpires},
		{"StoredResultIsACopy", storedResultIsACopy},
		{"KeysAreBytes", keysAreBytes},
		{"LapsedKeyIsForgottenAfterKeep", lapsedForgotten},
		{"EndedLeaseIsTakenOver", endedLease},
		{"LookupChangesNothing", lookup},
		{"ResolveReplacesOnlyWhatItSaw", resolve},
		{"OneOfManyResolves", oneResolve},
		{"AcquireTellsTheTime", tellsTime},
	}
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) { c.fn(t, newStore(t)) })
	}
}

func mustAcquire(t *testing.T, s idempotency.Store, key, fp string) idempotency.Record {
	t.Helper()
	r, err := s.Acquire(t.Context(), key, fp, lease, time.Hour)
	if err != nil {
		t.Fatalf("Acquire(%q): %v", key, err)
	}
	if r.State != idempotency.Acquired {
		t.Fatalf("Acquire(%q) = %v, want acquired", key, r.State)
	}
	if r.Token == "" {
		t.Fatal("Acquire returned an empty token")
	}
	return r
}

// hold acquires "k" for longer than any check takes, however slow the machine.
func hold(t *testing.T, s idempotency.Store) idempotency.Record {
	t.Helper()
	r, err := s.Acquire(t.Context(), "k", "fp", time.Hour, ttl)
	if err != nil || r.State != idempotency.Acquired {
		t.Fatalf("Acquire: %+v, %v", r, err)
	}
	return r
}

func expect(t *testing.T, s idempotency.Store, key, fp string, want idempotency.State) idempotency.Record {
	t.Helper()
	r, err := s.Acquire(t.Context(), key, fp, lease, time.Hour)
	if err != nil {
		t.Fatalf("Acquire(%q): %v", key, err)
	}
	if r.State != want {
		t.Fatalf("Acquire(%q) = %v, want %v", key, r.State, want)
	}
	return r
}

func acquireNew(t *testing.T, s idempotency.Store) {
	r := mustAcquire(t, s, "k", "fp")
	if r.Fingerprint != "fp" || r.TakenOver || r.Fence == 0 {
		t.Fatalf("record %+v", r)
	}
}

func duplicateWhileHeld(t *testing.T, s idempotency.Store) {
	hold(t, s)
	if r := expect(t, s, "k", "fp", idempotency.InFlight); r.Fingerprint != "fp" {
		t.Fatalf("fingerprint %q", r.Fingerprint)
	}
	// Another call under the same key learns the stored fingerprint, so the
	// middleware can report a conflict.
	if r := expect(t, s, "k", "other", idempotency.InFlight); r.Fingerprint != "fp" {
		t.Fatalf("fingerprint %q, want the stored one", r.Fingerprint)
	}
}

func completeThenReplay(t *testing.T, s idempotency.Store) {
	ctx := t.Context()
	r := mustAcquire(t, s, "k", "fp")
	if err := s.Complete(ctx, "k", r.Token, []byte(`{"ok":1}`), ttl); err != nil {
		t.Fatal(err)
	}
	d := expect(t, s, "k", "fp", idempotency.Done)
	if string(d.Result) != `{"ok":1}` || d.Fingerprint != "fp" {
		t.Fatalf("record %+v", d)
	}
	if err := s.Complete(ctx, "k", r.Token, []byte(`{}`), ttl); !errors.Is(err, idempotency.ErrNotHolder) {
		t.Fatalf("second Complete: %v, want ErrNotHolder", err)
	}
}

func releaseFreesKey(t *testing.T, s idempotency.Store) {
	r := mustAcquire(t, s, "k", "fp")
	if err := s.Release(t.Context(), "k", r.Token); err != nil {
		t.Fatal(err)
	}
	if n := mustAcquire(t, s, "k", "fp"); n.TakenOver {
		t.Fatal("a released key reported a takeover")
	}
}

func takeoverAfterLapse(t *testing.T, s idempotency.Store) {
	ctx := t.Context()
	old := mustAcquire(t, s, "k", "fp")
	time.Sleep(2 * lease)
	n := mustAcquire(t, s, "k", "fp")
	if !n.TakenOver || n.Fence <= old.Fence || n.Token == old.Token {
		t.Fatalf("takeover %+v after %+v", n, old)
	}
	for name, err := range map[string]error{
		"Extend":   s.Extend(ctx, "k", old.Token, lease),
		"Complete": s.Complete(ctx, "k", old.Token, []byte(`{}`), ttl),
		"Release":  s.Release(ctx, "k", old.Token),
	} {
		if !errors.Is(err, idempotency.ErrNotHolder) {
			t.Errorf("stale %s: %v, want ErrNotHolder", name, err)
		}
	}
	if err := s.Complete(ctx, "k", n.Token, []byte(`{}`), ttl); err != nil {
		t.Fatalf("new holder Complete: %v", err)
	}
}

func noTakeoverForOtherCall(t *testing.T, s idempotency.Store) {
	mustAcquire(t, s, "k", "fp")
	time.Sleep(2 * lease)
	// A different call reusing the key must not inherit a lapsed hold.
	if r := expect(t, s, "k", "other", idempotency.Lapsed); r.Fingerprint != "fp" {
		t.Fatalf("fingerprint %q", r.Fingerprint)
	}
}

func holderKeepsKeyPastLease(t *testing.T, s idempotency.Store) {
	ctx := t.Context()
	r := mustAcquire(t, s, "k", "fp")
	time.Sleep(2 * lease)
	// Nobody took it over, so the holder may still renew and finish.
	if err := s.Extend(ctx, "k", r.Token, lease); err != nil {
		t.Fatalf("Extend past lease: %v", err)
	}
	if err := s.Complete(ctx, "k", r.Token, []byte(`{}`), ttl); err != nil {
		t.Fatalf("Complete past lease: %v", err)
	}
	expect(t, s, "k", "fp", idempotency.Done)
}

func wrongTokenRefused(t *testing.T, s idempotency.Store) {
	ctx := t.Context()
	mustAcquire(t, s, "k", "fp")
	for name, err := range map[string]error{
		"Extend":   s.Extend(ctx, "k", "forged", lease),
		"Complete": s.Complete(ctx, "k", "forged", []byte(`{}`), ttl),
		"Release":  s.Release(ctx, "k", "forged"),
		"Unknown":  s.Complete(ctx, "missing", "forged", []byte(`{}`), ttl),
	} {
		if !errors.Is(err, idempotency.ErrNotHolder) {
			t.Errorf("%s with a wrong token: %v, want ErrNotHolder", name, err)
		}
	}
}

func fencesGrow(t *testing.T, s idempotency.Store) {
	var last uint64
	for i := range 20 {
		r := mustAcquire(t, s, fmt.Sprintf("k%d", i), "fp")
		if r.Fence <= last {
			t.Fatalf("fence %d after %d", r.Fence, last)
		}
		last = r.Fence
	}
}

func oneWinner(t *testing.T, s idempotency.Store) {
	const n = 64
	var wg sync.WaitGroup
	var mu sync.Mutex
	won := 0
	for range n {
		wg.Go(func() {
			r, err := s.Acquire(t.Context(), "k", "fp", time.Minute, time.Hour)
			if err != nil {
				t.Error(err)
				return
			}
			if r.State == idempotency.Acquired {
				mu.Lock()
				won++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if won != 1 {
		t.Fatalf("%d of %d concurrent callers acquired one key", won, n)
	}
}

func resultExpires(t *testing.T, s idempotency.Store) {
	r := mustAcquire(t, s, "k", "fp")
	if err := s.Complete(t.Context(), "k", r.Token, []byte(`{}`), lease); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * lease)
	if n := mustAcquire(t, s, "k", "fp"); n.TakenOver {
		t.Fatal("an expired result reported a takeover")
	}
}

func storedResultIsACopy(t *testing.T, s idempotency.Store) {
	r := mustAcquire(t, s, "k", "fp")
	buf := []byte(`{"a":1}`)
	if err := s.Complete(t.Context(), "k", r.Token, buf, ttl); err != nil {
		t.Fatal(err)
	}
	buf[2] = 'X'
	if d := expect(t, s, "k", "fp", idempotency.Done); string(d.Result) != `{"a":1}` {
		t.Fatalf("stored result changed with the caller's buffer: %s", d.Result)
	}
}

func keysAreBytes(t *testing.T, s idempotency.Store) {
	for _, key := range []string{"k", "K", "k\x00", "k\x00a", "k ", "\xff", "\u00e9", "e\u0301", "'"} {
		mustAcquire(t, s, key, "fp") // fails if it matches an earlier one
	}
}

func state(t *testing.T, s idempotency.Store, key string, want idempotency.State) idempotency.Record {
	t.Helper()
	r, err := s.Lookup(t.Context(), key)
	if err != nil {
		t.Fatalf("Lookup(%q): %v", key, err)
	}
	if r.State != want {
		t.Fatalf("Lookup(%q) = %v, want %v", key, r.State, want)
	}
	return r
}

func lapsedForgotten(t *testing.T, s idempotency.Store) {
	ctx := t.Context()
	r, err := s.Acquire(ctx, "k", "fp", lease, lease)
	if err != nil {
		t.Fatal(err)
	}
	// Extending the lease must also move the time to forget the key.
	time.Sleep(lease / 2)
	const longer = 20 * lease // far more than a slow machine loses between the lines
	if err := s.Extend(ctx, "k", r.Token, longer); err != nil {
		t.Fatal(err)
	}
	time.Sleep(3 * lease)
	state(t, s, "k", idempotency.InFlight)
	time.Sleep(longer)
	state(t, s, "k", idempotency.Free)
	if n := mustAcquire(t, s, "k", "other"); n.TakenOver {
		t.Fatal("a forgotten key reported a takeover")
	}
}

func endedLease(t *testing.T, s idempotency.Store) {
	ctx := t.Context()
	old, err := s.Acquire(ctx, "k", "fp", time.Hour, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Extend(ctx, "k", old.Token, 0); err != nil {
		t.Fatal(err)
	}
	state(t, s, "k", idempotency.Lapsed)
	n := mustAcquire(t, s, "k", "fp")
	if !n.TakenOver || n.Vanished != old.Fence {
		t.Fatalf("record %+v, want a takeover from fence %d", n, old.Fence)
	}
}

func lookup(t *testing.T, s idempotency.Store) {
	state(t, s, "k", idempotency.Free)
	r := hold(t, s)
	if l := state(t, s, "k", idempotency.InFlight); l.Fingerprint != "fp" || l.Token != "" {
		t.Fatalf("record %+v", l)
	}
	if err := s.Extend(t.Context(), "k", r.Token, 0); err != nil {
		t.Fatal(err)
	}
	state(t, s, "k", idempotency.Lapsed)
	// Looking took nothing: the holder can still finish.
	if err := s.Complete(t.Context(), "k", r.Token, []byte(`{"ok":1}`), ttl); err != nil {
		t.Fatal(err)
	}
	if l := state(t, s, "k", idempotency.Done); string(l.Result) != `{"ok":1}` || l.Fingerprint != "fp" {
		t.Fatalf("record %+v", l)
	}
}

func resolve(t *testing.T, s idempotency.Store) {
	ctx := t.Context()
	refused := func(why string, old idempotency.Record) {
		t.Helper()
		if err := s.Resolve(ctx, "k", old, []byte("new")); !errors.Is(err, idempotency.ErrNotHolder) {
			t.Fatalf("Resolve %s: %v, want ErrNotHolder", why, err)
		}
	}
	resolved := func(old idempotency.Record, result []byte) {
		t.Helper()
		if err := s.Resolve(ctx, "k", old, result); err != nil {
			t.Fatalf("Resolve: %v", err)
		}
	}
	extend := func(r idempotency.Record, lease time.Duration) {
		t.Helper()
		if err := s.Extend(ctx, "k", r.Token, lease); err != nil {
			t.Fatal(err)
		}
	}
	refused("without a record", idempotency.Record{State: idempotency.Done})
	refused("of a free key", state(t, s, "k", idempotency.Free))
	r := hold(t, s)
	refused("of a held key", state(t, s, "k", idempotency.InFlight))
	extend(r, 0)
	lapsed := state(t, s, "k", idempotency.Lapsed)
	if lapsed.Fence != r.Fence {
		t.Fatalf("Lookup returned fence %d, want %d", lapsed.Fence, r.Fence)
	}
	extend(r, time.Hour)
	refused("of a key that was renewed since", lapsed)
	if err := s.Complete(ctx, "k", r.Token, []byte("unknown"), ttl); err != nil {
		t.Fatal(err)
	}
	refused("of a key that was completed since", lapsed)
	unknown := state(t, s, "k", idempotency.Done)
	other := unknown
	other.Result = []byte("other")
	refused("of another result", other)
	resolved(unknown, []byte("known"))
	if d := expect(t, s, "k", "fp", idempotency.Done); string(d.Result) != "known" {
		t.Fatalf("result %q", d.Result)
	}
	refused("of a result that was replaced", unknown)
	resolved(state(t, s, "k", idempotency.Done), nil)
	state(t, s, "k", idempotency.Free)

	// A lapsed hold can be settled too, and then its holder is too late.
	for _, result := range [][]byte{[]byte("known"), nil} {
		r = hold(t, s)
		extend(r, 0)
		resolved(state(t, s, "k", idempotency.Lapsed), result)
		if err := s.Complete(ctx, "k", r.Token, []byte("late"), ttl); !errors.Is(err, idempotency.ErrNotHolder) {
			t.Fatalf("late Complete: %v, want ErrNotHolder", err)
		}
		if result != nil {
			resolved(state(t, s, "k", idempotency.Done), nil)
		}
	}

	// Resolving does not change how long the key is remembered.
	const kept = 20 * lease
	if err := s.Complete(ctx, "k", hold(t, s).Token, []byte("unknown"), kept); err != nil {
		t.Fatal(err)
	}
	time.Sleep(kept / 2)
	resolved(state(t, s, "k", idempotency.Done), []byte("known"))
	state(t, s, "k", idempotency.Done)
	time.Sleep(kept * 3 / 4)
	state(t, s, "k", idempotency.Free)
}

func oneResolve(t *testing.T, s idempotency.Store) {
	ctx := t.Context()
	r := mustAcquire(t, s, "k", "fp")
	if err := s.Complete(ctx, "k", r.Token, []byte("unknown"), ttl); err != nil {
		t.Fatal(err)
	}
	for round := range 20 {
		old := state(t, s, "k", idempotency.Done)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var won []string
		for i := range 8 {
			wg.Go(func() {
				result := fmt.Sprintf("known %d-%d", round, i)
				switch err := s.Resolve(ctx, "k", old, []byte(result)); {
				case err == nil:
					mu.Lock()
					defer mu.Unlock()
					won = append(won, result)
				case !errors.Is(err, idempotency.ErrNotHolder):
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if len(won) != 1 {
			t.Fatalf("%d of 8 callers replaced the same result", len(won))
		}
		if d := state(t, s, "k", idempotency.Done); string(d.Result) != won[0] {
			t.Fatalf("result %q, want %q", d.Result, won[0])
		}
	}
}

func tellsTime(t *testing.T, s idempotency.Store) {
	a := mustAcquire(t, s, "a", "fp")
	time.Sleep(lease)
	b := mustAcquire(t, s, "b", "fp")
	if d := b.Now.Sub(a.Now); d < lease/2 || d > time.Minute {
		t.Fatalf("acquired at %v and %v, %v apart", a.Now, b.Now, lease)
	}
}
