package postgresstore_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/postgresstore"
	"github.com/agvel-ai/mcp-idempotency/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// openDB opens the database the tests may write to. Every test makes tables of
// its own.
func openDB(t testing.TB) *sql.DB {
	t.Helper()
	url := os.Getenv("IDEMPOTENCY_TEST_POSTGRES")
	if url == "" {
		t.Skip("IDEMPOTENCY_TEST_POSTGRES is not set")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

var tables atomic.Int64

func newStore(t testing.TB, db *sql.DB) (*postgresstore.Store, string) {
	t.Helper()
	opts := postgresstore.Options{Table: fmt.Sprintf("keys_%d_%d", os.Getpid(), tables.Add(1))}
	schema, err := postgresstore.Schema(opts)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // running it again changes nothing
		if _, err := db.Exec(schema); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { db.Exec(`DROP TABLE ` + opts.Table) })
	s, err := postgresstore.New(db, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s, opts.Table
}

func TestStore(t *testing.T) {
	db := openDB(t)
	storetest.Run(t, func(t *testing.T) idempotency.Store {
		s, _ := newStore(t, db)
		return s
	})
}

func newTx(t *testing.T, db *sql.DB) (*postgresstore.Store, storetest.Effects) {
	s, table := newStore(t, db)
	effects := "effects_" + table
	if _, err := db.Exec(`CREATE TABLE ` + effects + ` (id bigint GENERATED ALWAYS AS IDENTITY, n int)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Exec(`DROP TABLE ` + effects) })
	return s, storetest.Effects{
		Insert: `INSERT INTO ` + effects + ` (n) VALUES (1)`,
		Broken: `INSERT INTO nowhere VALUES (1)`,
		Count: func(t *testing.T) (n int) {
			if err := db.QueryRow(`SELECT count(*) FROM ` + effects).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		},
	}
}

func TestTxStore(t *testing.T) {
	db := openDB(t)
	storetest.RunTx(t, func(t *testing.T) (idempotency.TxStore, storetest.Effects) { return newTx(t, db) })
}

// The database, not the server, ends a transaction whose holder stalls.
func TestStalledTransactionIsEnded(t *testing.T) {
	db := openDB(t)
	s, e := newTx(t, db)
	ctx := t.Context()
	_, tx, err := s.Begin(ctx, "k", "fp", 200*time.Millisecond, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.SQL().Exec(e.Insert); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		r, next, err := s.Begin(ctx, "k", "fp", time.Minute, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if r.State == idempotency.Acquired {
			if r.TakenOver {
				t.Fatal("a rolled back claim left a record")
			}
			if _, err := next.SQL().Exec(e.Insert); err != nil {
				t.Fatal(err)
			}
			if err := next.Commit(ctx, []byte(`{}`)); err != nil {
				t.Fatal(err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the stalled transaction still holds the key")
		}
	}
	// The stalled holder wakes up. The key is done, but not by it.
	if err := tx.Commit(ctx, []byte(`{"late":1}`)); !errors.Is(err, idempotency.ErrRolledBack) {
		t.Fatalf("late Commit: %v, want ErrRolledBack", err)
	}
	if n := e.Count(t); n != 1 {
		t.Fatalf("%d effects", n)
	}
}

// Losing the connection in a transaction leaves nothing, and the store says so.
func TestLostConnection(t *testing.T) {
	db := openDB(t)
	s, e := newTx(t, db)
	ctx := t.Context()
	_, tx, err := s.Begin(ctx, "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var pid int
	if err := tx.SQL().QueryRow(`SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.SQL().Exec(e.Insert); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`SELECT pg_terminate_backend($1)`, pid); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx, []byte(`{}`)); !errors.Is(err, idempotency.ErrRolledBack) {
		t.Fatalf("Commit: %v, want ErrRolledBack", err)
	}
	if n := e.Count(t); n != 0 {
		t.Fatalf("%d effects", n)
	}
}

// What clients do most takes one round trip: claiming a new key, and learning
// that a key is done or held.
func TestRoundTrips(t *testing.T) {
	db, lossy := openLossy(t)
	s, _ := newStore(t, db)
	ctx := t.Context()
	if _, err := s.Acquire(ctx, "first", "fp", time.Minute, time.Hour); err != nil { // this one also sweeps
		t.Fatal(err)
	}
	acquire := func(want idempotency.State) idempotency.Record {
		t.Helper()
		before := lossy.trips.Load()
		r, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
		if err != nil || r.State != want {
			t.Fatalf("Acquire: %+v, %v, want %v", r, err, want)
		}
		if n := lossy.trips.Load() - before; n != 1 {
			t.Errorf("%v took %d round trips", want, n)
		}
		return r
	}
	r := acquire(idempotency.Acquired)
	acquire(idempotency.InFlight)
	if err := s.Complete(ctx, "k", r.Token, []byte(`{}`), time.Hour); err != nil {
		t.Fatal(err)
	}
	acquire(idempotency.Done)
}

// However claims, releases and expiries fall together, a key has one holder at
// a time, and each holder's fence is higher than the last one's.
func TestHoldersNeverOverlap(t *testing.T) {
	db := openDB(t)
	db.SetMaxOpenConns(16)
	s, _ := newStore(t, db)
	ctx := t.Context()
	var mu sync.Mutex
	held, fences := map[string]bool{}, map[string]uint64{}
	take := func(key string, r idempotency.Record) {
		mu.Lock()
		defer mu.Unlock()
		if held[key] || r.Fence <= fences[key] {
			t.Errorf("%s: fence %d after %d, held: %v", key, r.Fence, fences[key], held[key])
		}
		held[key], fences[key] = true, r.Fence
	}
	drop := func(key string) {
		mu.Lock()
		defer mu.Unlock()
		held[key] = false
	}
	work := func() { time.Sleep(200 * time.Microsecond) }
	var wg sync.WaitGroup
	var claims atomic.Int64
	for w := range 16 {
		wg.Go(func() {
			for i := range 150 {
				key := fmt.Sprint("k", (w+i)%3)
				if i%3 == 0 {
					r, tx, err := s.Begin(ctx, key, "fp", time.Minute, time.Millisecond)
					if err != nil {
						t.Error(err)
						return
					}
					if r.State == idempotency.Acquired {
						claims.Add(1)
						take(key, r)
						work()
						drop(key)
						if i%2 == 0 {
							err = tx.Commit(ctx, []byte(`{}`))
						} else {
							err = tx.Rollback()
						}
						if err != nil {
							t.Error(err)
						}
					}
					continue
				}
				r, err := s.Acquire(ctx, key, "fp", time.Minute, time.Millisecond)
				if err != nil {
					t.Error(err)
					return
				}
				if r.State == idempotency.Acquired {
					claims.Add(1)
					take(key, r)
					work()
					drop(key)
					if i%2 == 0 {
						err = s.Complete(ctx, key, r.Token, []byte(`{}`), time.Millisecond)
					} else {
						err = s.Release(ctx, key, r.Token)
					}
					if err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	wg.Wait()
	if claims.Load() < 100 {
		t.Errorf("only %d claims", claims.Load())
	}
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

func acquired(t *testing.T, s *postgresstore.Store, key string) idempotency.Record {
	t.Helper()
	r, err := s.Acquire(t.Context(), key, "fp", time.Minute, time.Hour)
	if err != nil || r.State != idempotency.Acquired || r.TakenOver {
		t.Fatalf("Acquire: %+v, %v", r, err)
	}
	return r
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

// lossyConnector makes connections that count their round trips and fail on
// request.
type lossyConnector struct {
	driver.Connector
	trips     atomic.Int64
	loseClaim atomic.Bool  // lose the answer to the next claim in one statement
	badSent   atomic.Bool  // the same, but report driver.ErrBadConn, as lib/pq does
	badUnsent atomic.Bool  // report driver.ErrBadConn without running the next such claim
	lose      atomic.Bool  // lose the answer to the next commit
	outage    atomic.Int64 // then fail to begin this many transactions
	delay     atomic.Bool  // hold back the next claim until arrive
	late      func(context.Context) error

	badTakeover atomic.Bool // report driver.ErrBadConn for the next claim that takes more
	between     func()      // called once that one's transaction is over
}

func openLossy(t *testing.T) (*sql.DB, *lossyConnector) {
	t.Helper()
	url := os.Getenv("IDEMPOTENCY_TEST_POSTGRES")
	cfg, err := pgx.ParseConfig(url)
	if url == "" || err != nil {
		t.Skip("IDEMPOTENCY_TEST_POSTGRES is not set: ", err)
	}
	c := &lossyConnector{Connector: stdlib.GetConnector(*cfg)}
	db := sql.OpenDB(c)
	t.Cleanup(func() { db.Close() })
	return db, c
}

func (c *lossyConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return lossyConn{conn.(*stdlib.Conn), c}, nil
}

// arrive lets the claim that was held back reach the database.
func (c *lossyConnector) arrive(t *testing.T) {
	t.Helper()
	if c.late == nil {
		t.Fatal("no claim was held back")
	}
	if err := c.late(t.Context()); err != nil {
		t.Fatal(err)
	}
	c.late = nil
}

type lossyConn struct {
	*stdlib.Conn
	c *lossyConnector
}

func (c lossyConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.c.trips.Add(1)
	return c.Conn.ExecContext(ctx, query, args)
}

func (c lossyConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.c.trips.Add(1)
	if strings.HasPrefix(query, "INSERT INTO") && c.c.badTakeover.CompareAndSwap(true, false) {
		return nil, driver.ErrBadConn
	}
	if !strings.HasPrefix(query, "WITH took") {
		return c.Conn.QueryContext(ctx, query, args)
	}
	run := func(ctx context.Context, conn driver.QueryerContext) error {
		rows, err := conn.QueryContext(ctx, query, args)
		if err != nil {
			return err
		}
		if err := rows.Next(make([]driver.Value, len(rows.Columns()))); err != nil && err != io.EOF {
			return err
		}
		return rows.Close()
	}
	switch {
	case c.c.delay.CompareAndSwap(true, false):
		c.c.late = func(ctx context.Context) error {
			conn, err := c.c.Connector.Connect(ctx)
			if err != nil {
				return err
			}
			defer conn.Close()
			return run(ctx, conn.(*stdlib.Conn))
		}
		return nil, errors.New("connection lost")
	case c.c.loseClaim.CompareAndSwap(true, false):
		if err := run(ctx, c.Conn); err != nil {
			return nil, err
		}
		return nil, errors.New("connection lost")
	case c.c.badSent.CompareAndSwap(true, false):
		if err := run(ctx, c.Conn); err != nil {
			return nil, err
		}
		return nil, driver.ErrBadConn
	case c.c.badUnsent.CompareAndSwap(true, false):
		return nil, driver.ErrBadConn
	}
	return c.Conn.QueryContext(ctx, query, args)
}

func (c lossyConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.c.trips.Add(1)
	if !c.c.lose.Load() && !c.c.loseClaim.Load() && c.c.outage.Add(-1) >= 0 {
		return nil, errors.New("the database is starting up")
	}
	tx, err := c.Conn.BeginTx(ctx, opts)
	return lossyTx{tx, c.c}, err
}

type lossyTx struct {
	driver.Tx
	c *lossyConnector
}

func (tx lossyTx) Rollback() error {
	err := tx.Tx.Rollback()
	if f := tx.c.between; f != nil && !tx.c.badTakeover.Load() {
		tx.c.between = nil
		f()
	}
	return err
}

func (tx lossyTx) Commit() error {
	err := tx.Tx.Commit()
	if err == nil && tx.c.lose.CompareAndSwap(true, false) {
		return errors.New("connection lost")
	}
	return err
}

func TestExpiredRowsAreSwept(t *testing.T) {
	db := openDB(t)
	s, table := newStore(t, db)
	ctx := t.Context()
	const rows = 20_000
	add := func(n int) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO `+table+` (key, fingerprint, token, until, forget_at)
			SELECT convert_to('old' || n, 'UTF8'), 'fp', 'token', now() - interval '1 hour', now() - interval '1 hour'
			FROM generate_series(1, $1::int) AS n`, n); err != nil {
			t.Fatal(err)
		}
	}
	left := func() (n int) {
		t.Helper()
		if err := db.QueryRow(`SELECT count(*) FROM ` + table + ` WHERE key LIKE 'old%'`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	add(rows)
	if _, err := db.Exec(`INSERT INTO ` + table + ` (key, fingerprint, token, until, forget_at) VALUES
		('kept', 'fp', 'token', now(), now() + interval '1 hour'), ('barred', 'fp', 'token', now() + interval '1 hour', now())`); err != nil {
		t.Fatal(err)
	}
	var pages, perPage int
	if err := db.QueryRow(`SELECT pg_relation_size($1::text::regclass) / current_setting('block_size')::int, max(n)
		FROM (SELECT count(*) AS n FROM `+table+` GROUP BY (ctid::text::point)[0]) AS p`, table).Scan(&pages, &perPage); err != nil {
		t.Fatal(err)
	}
	if pages < 3*64 {
		t.Fatalf("%d pages are too few for this test", pages)
	}

	// Each sweep takes its part, and none more than that.
	n := rows
	for range pages/64 + 1 {
		for i := range 32 {
			r, err := s.Acquire(ctx, "a", "fp", time.Minute, time.Hour)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Release(ctx, "a", r.Token); err != nil {
				t.Fatal(err)
			}
			now := left()
			if i > 0 && now != n {
				t.Fatalf("call %d deleted %d rows", i, n-now)
			}
			if n-now > 64*perPage {
				t.Fatalf("a call deleted %d rows, with %d on a page", n-now, perPage)
			}
			n = now
		}
	}
	if n != 0 {
		t.Errorf("%d expired rows after going round once", n)
	}
	if err := db.QueryRow(`SELECT count(*) FROM ` + table + ` WHERE key IN ('kept', 'barred')`).Scan(&n); err != nil || n != 2 {
		t.Errorf("%d rows left that had to stay, want 2 (%v)", n, err)
	}

	// A server that never sees many calls, and one that has only transactions.
	s2, table := newStore(t, db)
	add(100)
	_, tx, err := s2.Begin(ctx, "tx", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if n := left(); n != 0 {
		t.Errorf("%d expired rows after a server's first call", n)
	}
}

// The place of a row is only unique within its partition.
func TestSweepOfPartitions(t *testing.T) {
	db := openDB(t)
	table := fmt.Sprintf("keys_%d_parts", os.Getpid())
	schema, err := postgresstore.Schema(postgresstore.Options{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	schema = strings.Replace(schema, "WITH (fillfactor = 70)", "PARTITION BY HASH (key)", 1)
	for i := range 2 {
		schema += fmt.Sprintf("CREATE TABLE %s_%d PARTITION OF %[1]s FOR VALUES WITH (MODULUS 2, REMAINDER %[2]d);\n", table, i)
	}
	if _, err := db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Exec(`DROP TABLE ` + table) })
	// One partition has only rows that must stay, the other only expired ones.
	if _, err := db.Exec(`WITH k AS (SELECT convert_to('k' || i, 'UTF8') AS key FROM generate_series(1, 20000) AS i),
			p AS (SELECT key, satisfies_hash_partition($1::text::regclass, 2, 0, key) AS stays FROM k)
		INSERT INTO `+table+` (key, fingerprint, token, done, until, forget_at, result)
		SELECT key, 'fp', '', true, t, t, '{}' FROM p, LATERAL (SELECT now() + CASE WHEN stays THEN interval '1 hour' ELSE interval '-1 hour' END AS t) AS x`, table); err != nil {
		t.Fatal(err)
	}
	count := func(part int) (n int) {
		t.Helper()
		if err := db.QueryRow(fmt.Sprintf(`SELECT count(*) FROM %s_%d WHERE done`, table, part)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	kept, old := count(0), count(1)
	if kept < 5000 || old < 5000 {
		t.Fatalf("%d and %d rows", kept, old)
	}
	s, err := postgresstore.New(db, postgresstore.Options{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	for range 5 * 32 {
		if err := s.Release(t.Context(), "a", acquired(t, s, "a").Token); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(0); n != kept {
		t.Errorf("%d of %d rows left that had to stay", n, kept)
	}
	if n := count(1); n != 0 {
		t.Errorf("%d expired rows left", n)
	}
}

func TestTableNames(t *testing.T) {
	for name, ok := range map[string]bool{
		"": true, "keys": true, "app.keys": true, "Keys_2": true,
		`x"; DROP TABLE y; --`: false, "a.b.c": false, "1x": false, "a b": false, strings.Repeat("x", 64): false,
	} {
		schema, err := postgresstore.Schema(postgresstore.Options{Table: name})
		if (err == nil) != ok {
			t.Errorf("Schema(%q): %v", name, err)
		}
		if _, err := postgresstore.New(nil, postgresstore.Options{Table: name}); (err == nil) != ok {
			t.Errorf("New(%q): %v", name, err)
		}
		if name == "app.keys" && !strings.Contains(schema, `EXISTS "app"."keys" (`) {
			t.Errorf("schema:\n%s", schema)
		}
	}
}

func BenchmarkStore(b *testing.B) {
	db := openDB(b)
	db.SetMaxIdleConns(32)
	s, _ := newStore(b, db)
	b.Run("AcquireComplete", func(b *testing.B) {
		i := 0
		for b.Loop() {
			i++
			key := fmt.Sprint(b.Name(), b.N, i, time.Now().UnixNano())
			r, err := s.Acquire(context.Background(), key, "fp", time.Minute, time.Hour)
			if err != nil {
				b.Fatal(err)
			}
			if err := s.Complete(context.Background(), key, r.Token, []byte(`{}`), time.Hour); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("BeginCommit", func(b *testing.B) {
		for b.Loop() {
			_, tx, err := s.Begin(context.Background(), fmt.Sprint(time.Now().UnixNano()), "fp", time.Minute, time.Hour)
			if err != nil {
				b.Fatal(err)
			}
			if err := tx.Commit(context.Background(), []byte(`{}`)); err != nil {
				b.Fatal(err)
			}
		}
	})
}
