package sqlitestore_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/sqlitestore"
	"github.com/ashwingopalsamy/mcp-idempotency/storetest"
)

func openTx(t *testing.T) (*sqlitestore.Store, storetest.Effects) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	if _, err := s.DB().Exec(`CREATE TABLE effects (id INTEGER PRIMARY KEY, n INTEGER)`); err != nil {
		t.Fatal(err)
	}
	return s, storetest.Effects{
		Insert: `INSERT INTO effects (n) VALUES (1)`,
		Broken: `INSERT INTO nowhere VALUES (1)`,
		Count: func(t *testing.T) (n int) {
			if err := s.DB().QueryRow(`SELECT count(*) FROM effects`).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		},
	}
}

func TestTxStore(t *testing.T) {
	storetest.RunTx(t, func(t *testing.T) (idempotency.TxStore, storetest.Effects) { return openTx(t) })
}

// SQLite rolls back a whole transaction when it interrupts a write in it. A
// tool that ignores the error and goes on must not leave later writes behind
// without the record of its call.
func TestInterruptedWriteCannotEscapeTransaction(t *testing.T) {
	s, e := openTx(t)
	bg := t.Context()
	r, tx, err := s.Begin(bg, "k", "fp", time.Minute, time.Hour)
	if err != nil || r.State != idempotency.Acquired {
		t.Fatalf("%+v, %v", r, err)
	}
	ctx, cancel := context.WithTimeout(bg, 30*time.Millisecond)
	defer cancel()
	_, err = tx.SQL().ExecContext(ctx, `WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i < 1000000000) INSERT INTO effects (n) SELECT i FROM c`)
	if err == nil {
		t.Fatal("the long write was not interrupted")
	}
	_, later := tx.SQL().ExecContext(bg, e.Insert)
	t.Logf("interrupted: %v; the next write: %v", err, later)
	err = tx.Commit(bg, []byte(`{}`))
	if !errors.Is(err, idempotency.ErrRolledBack) {
		t.Fatalf("Commit: %v, want ErrRolledBack", err)
	}
	if n := e.Count(t); n != 0 {
		t.Fatalf("%d effects without a record", n)
	}
	if l, err := s.Lookup(bg, "k"); err != nil || l.State != idempotency.Free {
		t.Fatalf("%+v, %v", l, err)
	}
	// The guard is off again: other calls can commit.
	if a, err := s.Acquire(bg, "k", "fp", time.Minute, time.Hour); err != nil || a.State != idempotency.Acquired {
		t.Fatalf("%+v, %v", a, err)
	}
}
