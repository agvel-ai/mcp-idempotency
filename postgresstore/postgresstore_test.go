package postgresstore_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/postgresstore"
	"github.com/ashwingopalsamy/mcp-idempotency/storetest"
	_ "github.com/jackc/pgx/v5/stdlib"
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

func TestExpiredRowsAreSwept(t *testing.T) {
	db := openDB(t)
	s, table := newStore(t, db)
	ctx := t.Context()
	for i := range 250 {
		r, err := s.Acquire(ctx, fmt.Sprint("old", i), "fp", time.Minute, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Complete(ctx, fmt.Sprint("old", i), r.Token, []byte(`{}`), 0); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Acquire(ctx, "a", "fp", time.Minute, time.Hour); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"b", "c"} { // a transaction sweeps too
		_, tx, err := s.Begin(ctx, k, "fp", time.Minute, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := db.QueryRow(`SELECT count(*) FROM ` + table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 3 {
		t.Fatalf("%d rows left, want 3", n)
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
		if name == "app.keys" && !strings.Contains(schema, `"keys_forget_at" ON "app"."keys"`) {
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
