package postgresstore_test

import (
	"errors"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/storetest"
)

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
