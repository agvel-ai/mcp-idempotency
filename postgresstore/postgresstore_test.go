package postgresstore_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/postgresstore"
	"github.com/agvel-ai/mcp-idempotency/storetest"
)

func TestStore(t *testing.T) {
	db := openDB(t)
	storetest.Run(t, func(t *testing.T) idempotency.Store {
		s, _ := newStore(t, db)
		return s
	})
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
