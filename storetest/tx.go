package storetest

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
)

// Effects lets [RunTx] write to a table of the store's database, as a
// [idempotency.Transactional] tool would.
type Effects struct {
	// Insert is a statement that writes one row, such as
	// "INSERT INTO effects DEFAULT VALUES".
	Insert string
	// Broken is a statement that fails, such as one with a syntax error.
	Broken string
	// Count returns how many committed rows there are.
	Count func(t *testing.T) int
}

// RunTx runs the checks for a [idempotency.TxStore], each on a fresh store and
// an empty table from newStore. Run the checks of [Run] too.
func RunTx(t *testing.T, newStore func(t *testing.T) (idempotency.TxStore, Effects)) {
	checks := []struct {
		name string
		fn   func(*testing.T, idempotency.TxStore, Effects)
	}{
		{"CommitKeepsBoth", commitKeepsBoth},
		{"RollbackKeepsNeither", rollbackKeepsNeither},
		{"UndoKeepsTheResultOnly", undoKeepsResult},
		{"UndoAfterFailedStatement", undoAfterFailure},
		{"ContextEndsOnlyTheWait", contextEndsOnlyTheWait},
		{"DuplicateDoesNotRun", duplicateDoesNotRun},
		{"LookupSeesTheHolder", lookupSeesHolder},
		{"ToolCommitsByItself", toolCommits},
		{"ToolRollsBackByItself", toolRollsBack},
		{"OneTransactionUnderContention", oneTransaction},
		{"BeginFindsWhatAcquireLeft", beginAfterAcquire},
	}
	for _, c := range checks {
		t.Run(c.name, func(t *testing.T) {
			s, e := newStore(t)
			c.fn(t, s, e)
		})
	}
}

func begin(t *testing.T, s idempotency.TxStore, key string) (idempotency.Record, idempotency.Tx) {
	t.Helper()
	r, tx, err := s.Begin(t.Context(), key, "fp", time.Minute, ttl)
	if err != nil {
		t.Fatalf("Begin(%q): %v", key, err)
	}
	if r.State != idempotency.Acquired || tx == nil || r.Fence == 0 || r.TakenOver {
		t.Fatalf("Begin(%q) = %+v, want a fresh claim", key, r)
	}
	return r, tx
}

func insert(t *testing.T, tx idempotency.Tx, e Effects) {
	t.Helper()
	if _, err := tx.SQL().ExecContext(t.Context(), e.Insert); err != nil {
		t.Fatal(err)
	}
}

func effects(t *testing.T, e Effects, want int) {
	t.Helper()
	if n := e.Count(t); n != want {
		t.Fatalf("%d effects, want %d", n, want)
	}
}

func commitKeepsBoth(t *testing.T, s idempotency.TxStore, e Effects) {
	ctx := t.Context()
	_, tx := begin(t, s, "k")
	insert(t, tx, e)
	if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	tx.Rollback() // does nothing
	effects(t, e, 1)
	r, tx, err := s.Begin(ctx, "k", "fp", time.Minute, ttl)
	if err != nil || r.State != idempotency.Done || string(r.Result) != `{}` || tx != nil {
		t.Fatalf("Begin after Commit: %+v, %v, %v", r, tx, err)
	}
	expect(t, s, "k", "fp", idempotency.Done)
}

func rollbackKeepsNeither(t *testing.T, s idempotency.TxStore, e Effects) {
	_, tx := begin(t, s, "k")
	insert(t, tx, e)
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	effects(t, e, 0)
	_, tx = begin(t, s, "k")
	tx.Rollback()
}

func undoKeepsResult(t *testing.T, s idempotency.TxStore, e Effects) {
	ctx := t.Context()
	_, tx := begin(t, s, "k")
	insert(t, tx, e)
	if err := tx.Undo(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx, []byte(`{"isError":true}`)); err != nil {
		t.Fatal(err)
	}
	effects(t, e, 0)
	expect(t, s, "k", "fp", idempotency.Done)
}

func undoAfterFailure(t *testing.T, s idempotency.TxStore, e Effects) {
	ctx := t.Context()
	_, tx := begin(t, s, "k")
	insert(t, tx, e)
	if _, err := tx.SQL().ExecContext(ctx, e.Broken); err == nil {
		t.Fatal("the broken statement worked")
	}
	if err := tx.Undo(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	effects(t, e, 0)
	expect(t, s, "k", "fp", idempotency.Done)
}

func contextEndsOnlyTheWait(t *testing.T, s idempotency.TxStore, e Effects) {
	ctx := t.Context()
	bctx, cancel := context.WithCancel(ctx)
	r, tx, err := s.Begin(bctx, "k", "fp", time.Minute, ttl)
	if err != nil || r.State != idempotency.Acquired {
		t.Fatalf("Begin: %+v, %v", r, err)
	}
	insert(t, tx, e)
	cancel()
	time.Sleep(20 * time.Millisecond)
	insert(t, tx, e)
	if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	effects(t, e, 2)
}

func duplicateDoesNotRun(t *testing.T, s idempotency.TxStore, e Effects) {
	ctx := t.Context()
	_, tx := begin(t, s, "k")
	insert(t, tx, e)
	// Depending on the database, a duplicate is told at once or has to wait.
	dctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if r, dup, err := s.Begin(dctx, "k", "fp", time.Minute, ttl); dup != nil || !waitsOrSays(dctx, r, err) {
		t.Fatalf("duplicate Begin: %+v, %v, %v", r, dup, err)
	}
	if r, err := s.Acquire(dctx, "k", "fp", lease, ttl); !waitsOrSays(dctx, r, err) {
		t.Fatalf("duplicate Acquire: %+v, %v", r, err)
	}
	if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	effects(t, e, 1)
	expect(t, s, "k", "fp", idempotency.Done)
}

// waitsOrSays reports whether a store answered a duplicate rightly: that the key
// is held, or nothing until the context ended.
func waitsOrSays(ctx context.Context, r idempotency.Record, err error) bool {
	return err == nil && r.State == idempotency.InFlight || err != nil && ctx.Err() != nil
}

func lookupSeesHolder(t *testing.T, s idempotency.TxStore, e Effects) {
	_, tx := begin(t, s, "k")
	insert(t, tx, e)
	lctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if r, err := s.Lookup(lctx, "k"); !waitsOrSays(lctx, r, err) {
		t.Fatalf("Lookup while a transaction holds the key: %v, %v", r.State, err)
	}
	tx.Rollback()
	state(t, s, "k", idempotency.Free)
}

// A tool that commits by itself has acted. Its result is stored if it can
// still be, and if not, the key must not look free.
func toolCommits(t *testing.T, s idempotency.TxStore, e Effects) {
	ctx := t.Context()
	_, tx := begin(t, s, "stored")
	insert(t, tx, e)
	if err := tx.SQL().Commit(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	expect(t, s, "stored", "fp", idempotency.Done)

	for key, commit := range map[string]func(*sql.Tx) error{
		"crashed":        (*sql.Tx).Commit,
		"crashed in SQL": func(tx *sql.Tx) error { _, err := tx.ExecContext(ctx, "COMMIT"); return err },
	} {
		_, tx = begin(t, s, key)
		insert(t, tx, e)
		if err := commit(tx.SQL()); err != nil {
			t.Fatal(err)
		}
		tx.Rollback()
		state(t, s, key, idempotency.Lapsed)
		r, tx, err := s.Begin(ctx, key, "fp", time.Minute, ttl)
		if err != nil || !r.TakenOver {
			t.Fatalf("Begin after a crash: %+v, %v", r, err)
		}
		tx.Rollback()
	}
	effects(t, e, 3)
}

func toolRollsBack(t *testing.T, s idempotency.TxStore, e Effects) {
	_, tx := begin(t, s, "k")
	insert(t, tx, e)
	if err := tx.SQL().Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(t.Context(), []byte(`{}`)); !errors.Is(err, idempotency.ErrRolledBack) {
		t.Fatalf("Commit: %v, want ErrRolledBack", err)
	}
	effects(t, e, 0)
	state(t, s, "k", idempotency.Free)
}

func oneTransaction(t *testing.T, s idempotency.TxStore, e Effects) {
	ctx := t.Context()
	var committed atomic.Int64
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			for {
				r, tx, err := s.Begin(ctx, "k", "fp", time.Minute, ttl)
				switch {
				case err != nil:
					t.Error(err)
					return
				case r.State == idempotency.Done:
					return
				case r.State == idempotency.InFlight:
					time.Sleep(time.Millisecond)
					continue
				}
				if _, err := tx.SQL().ExecContext(ctx, e.Insert); err != nil {
					t.Error(err)
				}
				time.Sleep(5 * time.Millisecond)
				if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
					t.Error(err)
				}
				committed.Add(1)
				return
			}
		})
	}
	wg.Wait()
	if committed.Load() != 1 {
		t.Fatalf("%d transactions committed", committed.Load())
	}
	effects(t, e, 1)
}

func beginAfterAcquire(t *testing.T, s idempotency.TxStore, _ Effects) {
	ctx := t.Context()
	a, err := s.Acquire(ctx, "k", "fp", time.Hour, ttl)
	if err != nil {
		t.Fatal(err)
	}
	if r, tx, err := s.Begin(ctx, "k", "fp", time.Minute, ttl); err != nil || r.State != idempotency.InFlight || tx != nil {
		t.Fatalf("Begin on a held key: %+v, %v, %v", r, tx, err)
	}
	if err := s.Extend(ctx, "k", a.Token, 0); err != nil {
		t.Fatal(err)
	}
	r, tx, err := s.Begin(ctx, "k", "fp", time.Minute, ttl)
	if err != nil || !r.TakenOver || r.Vanished != a.Fence {
		t.Fatalf("Begin on a lapsed key: %+v, %v", r, err)
	}
	tx.Rollback()
	state(t, s, "k", idempotency.Lapsed)
}
