package postgresstore_test

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/postgresstore"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

func acquired(t *testing.T, s *postgresstore.Store, key string) idempotency.Record {
	t.Helper()
	r, err := s.Acquire(t.Context(), key, "fp", time.Minute, time.Hour)
	if err != nil || r.State != idempotency.Acquired || r.TakenOver {
		t.Fatalf("Acquire: %+v, %v", r, err)
	}
	return r
}

// A claim whose caller has given up may still reach the database later. It must
// not take the key for a call that will never run.
func TestLateClaimTakesNothing(t *testing.T) {
	db, lossy := openLossy(t)
	s, table := newStore(t, db)
	ctx := t.Context()
	for _, retried := range []bool{false, true} {
		key := fmt.Sprint("retried ", retried)
		lossy.delay.Store(true)
		if r, err := s.Acquire(ctx, key, "fp", time.Minute, time.Hour); err == nil {
			t.Fatalf("Acquire without an answer: %+v", r)
		}
		var first idempotency.Record
		if retried {
			first = acquired(t, s, key)
		}
		// The first call of another server sweeps the table in between.
		other, err := postgresstore.New(db, postgresstore.Options{Table: table})
		if err != nil {
			t.Fatal(err)
		}
		acquired(t, other, "other for "+key)
		lossy.arrive(t)
		if !retried {
			if r, err := s.Lookup(ctx, key); err != nil || r.State != idempotency.Free {
				t.Fatalf("the late claim left %+v, %v", r, err)
			}
			acquired(t, s, key)
			continue
		}
		if err := s.Complete(ctx, key, first.Token, []byte(`{}`), time.Hour); err != nil {
			t.Fatal(err)
		}
	}
}

// A driver may call a connection bad before or after it has sent the claim.
func TestBadConnection(t *testing.T) {
	db, lossy := openLossy(t)
	s, _ := newStore(t, db)
	ctx := t.Context()
	for name, bad := range map[string]*atomic.Bool{"sent": &lossy.badSent, "unsent": &lossy.badUnsent} {
		bad.Store(true)
		r, err := s.Acquire(ctx, name, "fp", time.Minute, time.Hour)
		if err != nil || r.State != idempotency.Acquired || r.Token == "" || r.Fence == 0 || r.Now.IsZero() || bad.Load() {
			t.Fatalf("%s: %+v, %v", name, r, err)
		}
		if err := s.Complete(ctx, name, r.Token, []byte(`{}`), time.Hour); err != nil {
			t.Fatal(err)
		}
		bad.Store(true)
		if r, err := s.Acquire(ctx, name, "fp", time.Minute, time.Hour); err != nil || r.State != idempotency.Done || bad.Load() {
			t.Fatalf("%s, again: %+v, %v", name, r, err)
		}
	}
}

// Another server gets the key between a claim that failed and its second try.
func TestKeyTakenAfterBadConnection(t *testing.T) {
	db := openDB(t)
	other, table := newStore(t, db)
	lossyDB, lossy := openLossy(t)
	s, err := postgresstore.New(lossyDB, postgresstore.Options{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	for i, want := range []idempotency.State{idempotency.InFlight, idempotency.Done, idempotency.Acquired} {
		key := fmt.Sprint("k", i)
		// A lapsed hold, since taking one over needs more than one statement.
		if _, err := other.Acquire(ctx, key, "fp", 0, time.Hour); err != nil {
			t.Fatal(err)
		}
		lossy.between = func() {
			r, err := other.Acquire(ctx, key, "fp", time.Minute, time.Hour)
			if err != nil || r.State != idempotency.Acquired || !r.TakenOver {
				t.Errorf("the other server: %+v, %v", r, err)
			}
			switch want {
			case idempotency.Done:
				err = other.Complete(ctx, key, r.Token, []byte(`{}`), time.Hour)
			case idempotency.Acquired:
				err = other.Release(ctx, key, r.Token)
			}
			if err != nil {
				t.Error(err)
			}
		}
		lossy.badTakeover.Store(true)
		r, err := s.Acquire(ctx, key, "fp", time.Minute, time.Hour)
		if lossy.badTakeover.Load() || lossy.between != nil {
			t.Fatal("no connection failed")
		}
		if err != nil || r.State != want || r.TakenOver {
			t.Errorf("%v, not taken over: got %+v, %v", want, r, err)
		}
	}
}

// Acquire returns when its caller gives up, and does not leave the key held.
//
// What it leaves to do goes on after it returned, so each case has connections of
// its own: that work would use up the faults meant for the next case.
func TestAcquireEndsWithContext(t *testing.T) {
	open := func(t *testing.T) (*sql.DB, *lossyConnector, *postgresstore.Store, string) {
		db, lossy := openLossy(t)
		s, table := newStore(t, db)
		acquired(t, s, "first") // which also sweeps
		return db, lossy, s, table
	}
	giveUp := func(t *testing.T, s *postgresstore.Store) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		began := time.Now()
		if r, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour); err == nil {
			t.Fatalf("Acquire: %+v", r)
		}
		if d := time.Since(began); d > time.Second {
			t.Errorf("returned after %v", d)
		}
	}
	// eventually takes the key once what was left to do is done.
	eventually := func(t *testing.T, s *postgresstore.Store, takenOver bool) {
		t.Helper()
		for began := time.Now(); ; time.Sleep(10 * time.Millisecond) {
			r, err := s.Acquire(t.Context(), "k", "fp", time.Minute, time.Hour)
			if err == nil && r.State == idempotency.Acquired {
				if r.TakenOver != takenOver {
					t.Errorf("got %+v, want TakenOver: %v", r, takenOver)
				}
				return
			}
			if time.Since(began) > 5*time.Second {
				t.Fatalf("still %+v, %v", r, err)
			}
		}
	}

	t.Run("before the claim", func(t *testing.T) {
		db, _, s, table := open(t)
		tx, err := db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.Exec(`LOCK TABLE ` + table + ` IN ACCESS EXCLUSIVE MODE`); err != nil {
			t.Fatal(err)
		}
		giveUp(t, s)
		if err := tx.Rollback(); err != nil {
			t.Fatal(err)
		}
		eventually(t, s, false)
	})
	t.Run("after the claim", func(t *testing.T) {
		_, lossy, s, _ := open(t)
		lossy.loseClaim.Store(true)
		lossy.outage.Store(1000) // longer than the caller waits
		giveUp(t, s)
		lossy.outage.Store(0)
		eventually(t, s, false)
	})
	// If the claim took over from a call that vanished, that call may have acted,
	// and the next retry has to know.
	t.Run("after a takeover", func(t *testing.T) {
		_, lossy, s, _ := open(t)
		if _, err := s.Acquire(t.Context(), "k", "fp", 0, time.Hour); err != nil {
			t.Fatal(err)
		}
		lossy.lose.Store(true)
		lossy.outage.Store(1000) // longer than the caller waits
		giveUp(t, s)
		lossy.outage.Store(0)
		eventually(t, s, true)
	})
}

// The server commits, but its answer never comes. The store finds out that it
// did, instead of leaving a key held that nobody knows of.
func TestLostAnswerToCommit(t *testing.T) {
	db, lossy := openLossy(t)
	s, e := newTx(t, db)
	ctx := t.Context()

	for _, takeover := range []bool{false, true} {
		key := fmt.Sprint("takeover ", takeover)
		if takeover {
			if _, err := s.Acquire(ctx, key, "fp", 0, time.Hour); err != nil {
				t.Fatal(err)
			}
		}
		lossy.lose.Store(takeover) // a takeover needs a transaction
		lossy.loseClaim.Store(!takeover)
		lossy.outage.Store(3)
		r, err := s.Acquire(ctx, key, "fp", time.Minute, time.Hour)
		if err != nil || r.State != idempotency.Acquired || r.TakenOver != takeover || r.Fence == 0 || r.Now.IsZero() {
			t.Fatalf("Acquire: %+v, %v", r, err)
		}
		if lossy.lose.Load() || lossy.loseClaim.Load() || lossy.outage.Load() >= 0 {
			t.Fatal("no answer was lost")
		}
		if err := s.Complete(ctx, key, r.Token, []byte(`{}`), time.Hour); err != nil {
			t.Fatal(err)
		}
	}

	_, tx, err := s.Begin(ctx, "tx", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.SQL().Exec(e.Insert); err != nil {
		t.Fatal(err)
	}
	lossy.lose.Store(true)
	if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if n := e.Count(t); n != 1 {
		t.Fatalf("%d effects", n)
	}
}

// When the database refuses a claim there is nothing to find out, so the error
// comes at once.
func TestRefusedClaimFailsAtOnce(t *testing.T) {
	db := openDB(t)
	s, err := postgresstore.New(db, postgresstore.Options{Table: "no_such_table"})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // the first already fails to sweep
		began := time.Now()
		if r, err := s.Acquire(t.Context(), "k", "fp", time.Minute, time.Hour); err == nil {
			t.Fatalf("Acquire: %+v", r)
		}
		if d := time.Since(began); d > 2*time.Second {
			t.Errorf("took %v", d)
		}
	}
}

// Under a stricter default isolation level, claims that meet do not fail.
func TestStrictDefaultIsolation(t *testing.T) {
	url := os.Getenv("IDEMPOTENCY_TEST_POSTGRES")
	cfg, err := pgx.ParseConfig(url)
	if url == "" || err != nil {
		t.Skip("IDEMPOTENCY_TEST_POSTGRES is not set: ", err)
	}
	cfg.RuntimeParams["default_transaction_isolation"] = "serializable"
	db := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(8)
	s, table := newStore(t, db)
	for i := range 30 {
		var wg sync.WaitGroup
		var won atomic.Int64
		for range 8 {
			wg.Go(func() {
				r, err := s.Acquire(t.Context(), fmt.Sprint(i), "fp", time.Minute, time.Hour)
				if err != nil {
					t.Error(err)
				}
				if r.State == idempotency.Acquired {
					won.Add(1)
				}
			})
		}
		wg.Wait()
		if won.Load() != 1 {
			t.Fatalf("%d winners", won.Load())
		}
	}

	// Someone else changes a row while its holder is about to.
	r, err := s.Acquire(t.Context(), "busy", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	other, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer other.Rollback()
	if _, err := other.Exec(`UPDATE ` + table + ` SET until = until WHERE key = 'busy'`); err != nil {
		t.Fatal(err)
	}
	completed := make(chan error)
	go func() { completed <- s.Complete(t.Context(), "busy", r.Token, []byte(`{}`), time.Hour) }()
	time.Sleep(50 * time.Millisecond)
	if err := other.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-completed; err != nil {
		t.Errorf("Complete: %v", err)
	}

	// Calls that have nothing to do with each other do not fail each other, not
	// even while old rows are swept.
	if _, err := db.Exec(`INSERT INTO "` + table + `" (key, fingerprint, token, until, forget_at)
		SELECT convert_to('old ' || i, 'UTF8'), '', '', now() - interval '1 hour', now() - interval '1 hour' FROM generate_series(1, 5000) i`); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 100 {
				key := fmt.Sprintf("own %d %d", w, i)
				r, err := s.Acquire(t.Context(), key, "fp", time.Minute, time.Hour)
				if err != nil {
					t.Error(err)
					return
				}
				if err := s.Complete(t.Context(), key, r.Token, []byte(`{}`), time.Hour); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
}
