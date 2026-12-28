package sqlitestore_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/sqlitestore"
)

// Whatever a caller has been told must still be so after a power cut, which
// leaves only what was synced.
func TestPowerCut(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	s := open(t, path)
	if _, err := s.DB().Exec(`CREATE TABLE effects (key TEXT)`); err != nil {
		t.Fatal(err)
	}
	// Few enough commits follow that SQLite does not copy any to the database.
	database, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	type fact struct {
		state  idempotency.State
		effect bool
	}
	// cut is a power cut: what is on the disk, and what callers had been told.
	type cut struct {
		log   []byte
		facts map[string]fact
	}
	var mu sync.Mutex
	told := map[string]fact{}
	var disk []byte // the log as last synced
	var cuts []cut
	s.SetSync(func(path string) error {
		log, err := os.ReadFile(path)
		time.Sleep(2 * time.Millisecond) // in which nobody may be told what is in log
		mu.Lock()
		defer mu.Unlock()
		cuts = append(cuts, cut{disk, maps.Clone(told)})
		disk = log
		return err
	})
	tell := func(key string, f fact) {
		mu.Lock()
		defer mu.Unlock()
		told[key] = f
	}
	// change is for an operation that ends one state: until it returns, both the
	// old and the new one are right.
	change := func(key string) {
		mu.Lock()
		defer mu.Unlock()
		delete(told, key)
	}
	ctx := t.Context()
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 8 {
				key := fmt.Sprint(w, "-", i)
				if i%4 == 3 {
					_, tx, err := s.Begin(ctx, key, "fp", time.Minute, time.Hour)
					if err != nil {
						t.Error(err)
						return
					}
					if _, err := tx.SQL().Exec(`INSERT INTO effects VALUES (?)`, key); err != nil {
						t.Error(err)
					}
					if err := tx.Commit(ctx, []byte(`{}`)); err != nil {
						t.Error(err)
					}
					tell(key, fact{idempotency.Done, true})
					continue
				}
				r, err := s.Acquire(ctx, key, "fp", time.Minute, time.Hour)
				if err != nil {
					t.Error(err)
					return
				}
				tell(key, fact{state: idempotency.InFlight})
				switch i % 4 {
				case 0:
					change(key)
					err = s.Complete(ctx, key, r.Token, []byte(`{}`), time.Hour)
					tell(key, fact{state: idempotency.Done})
				case 1:
					change(key)
					err = s.Release(ctx, key, r.Token)
					tell(key, fact{state: idempotency.Free})
				}
				if err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	cuts = append(cuts, cut{disk, told})

	checked := 0
	for _, c := range cuts {
		if c.log == nil {
			continue
		}
		after := filepath.Join(t.TempDir(), "keys.db")
		if err := errors.Join(os.WriteFile(after, database, 0o600), os.WriteFile(after+"-wal", c.log, 0o600)); err != nil {
			t.Fatal(err)
		}
		restarted := open(t, after)
		for key, f := range c.facts {
			checked++
			r, err := restarted.Lookup(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			var effects int
			if err := restarted.DB().QueryRow(`SELECT count(*) FROM effects WHERE key = ?`, key).Scan(&effects); err != nil {
				t.Fatal(err)
			}
			if r.State != f.state && f.state != idempotency.InFlight || r.State == idempotency.Free && f.state != idempotency.Free || (effects == 1) != f.effect {
				t.Errorf("%s: %v with %d effects after the power cut, but a caller was told %+v", key, r.State, effects, f)
			}
		}
		restarted.Close()
	}
	if checked < 100 {
		t.Errorf("only %d facts checked", checked)
	}
}

// While one sync runs, everyone else can commit, and one more serves them all.
func TestCallsShareSyncs(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	var syncs atomic.Int64
	s.SetSync(func(string) error { syncs.Add(1); time.Sleep(10 * time.Millisecond); return nil })
	const callers, calls = 16, 10
	var wg sync.WaitGroup
	for w := range callers {
		wg.Go(func() {
			for i := range calls {
				key := fmt.Sprint(w, "-", i)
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
	if n := syncs.Load(); n > 2*callers*calls/3 {
		t.Errorf("%d syncs for %d commits", n, 2*callers*calls)
	}
}

// Another process may see that a call is done before that is on disk. It must not
// say so any earlier, or a power cut could take it back.
func TestDoneIsSyncedBeforeAnyoneIsTold(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	a, b := open(t, path), open(t, path)
	ctx := t.Context()
	r, err := a.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	committed, diskIsBack := make(chan struct{}), make(chan struct{})
	a.SetSync(func(string) error { close(committed); <-diskIsBack; return nil })
	var syncs atomic.Int64
	b.SetSync(func(string) error { syncs.Add(1); return nil })
	completed := make(chan error)
	go func() { completed <- a.Complete(ctx, "k", r.Token, []byte(`{}`), time.Hour) }()
	<-committed
	for name, look := range map[string]func() (idempotency.Record, error){
		"Acquire": func() (idempotency.Record, error) { return b.Acquire(ctx, "k", "fp", time.Minute, time.Hour) },
		"Lookup":  func() (idempotency.Record, error) { return b.Lookup(ctx, "k") },
	} {
		before := syncs.Load()
		// One after another, so that each connection b looks with is used.
		for range 12 {
			if r, err := look(); err != nil || r.State != idempotency.Done {
				t.Fatalf("%s: %+v, %v", name, r, err)
			}
		}
		n := syncs.Load() - before
		if name == "Acquire" && before == 0 && n == 0 || n > 4 {
			t.Errorf("%s: %d syncs", name, n)
		}
	}
	if syncs.Load() == 0 {
		t.Error("nothing was synced")
	}
	close(diskIsBack)
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
}

// After a failed sync the system may have dropped the data, and a later sync
// would not say so.
func TestFailedSyncIsFinal(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	ctx := t.Context()
	r, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	_, tx, err := s.Begin(ctx, "tx", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("I/O error")
	fail := true
	s.SetSync(func(string) error {
		if fail {
			return failure
		}
		return nil
	})
	if err := tx.Commit(ctx, []byte(`{}`)); !errors.Is(err, failure) || errors.Is(err, idempotency.ErrRolledBack) {
		t.Errorf("Commit: %v", err)
	}
	fail = false
	if err := s.Complete(ctx, "k", r.Token, []byte(`{}`), time.Hour); !errors.Is(err, failure) {
		t.Errorf("Complete: %v", err)
	}
	if _, err := s.Acquire(ctx, "new", "fp", time.Minute, time.Hour); !errors.Is(err, failure) {
		t.Errorf("Acquire: %v", err)
	}
	if r, _, err := s.Begin(ctx, "new", "fp", time.Minute, time.Hour); !errors.Is(err, failure) {
		t.Errorf("Begin: %+v, %v", r, err)
	}
	if r, err := s.Acquire(ctx, "tx", "fp", time.Minute, time.Hour); !errors.Is(err, failure) {
		t.Errorf("Acquire of a call that may not last: %+v, %v", r, err)
	}
}

func TestExpiredRowsAreSwept(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	ctx := t.Context()
	exec := func(query string) {
		t.Helper()
		if _, err := s.DB().Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	// 200 rows that stay, then 100 that have expired.
	exec(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300)
		INSERT INTO idempotency_keys (key, fingerprint, token, until, forget_at)
		SELECT CAST('old' || i AS BLOB), 'fp', '', 1, CASE WHEN i <= 200 THEN 9e15 ELSE 1 END FROM n`)
	// Every 32nd call looks at 128 rows, and starts over after the last.
	want := []int{100, 100 - (256 - 200), 0, 0}
	for i := range 32*3 + 1 {
		if i == 32*3 {
			exec(`UPDATE idempotency_keys SET forget_at = 1 WHERE fence = 1`)
		}
		if _, err := s.Acquire(ctx, fmt.Sprint(i), "fp", time.Minute, time.Hour); err != nil {
			t.Fatal(err)
		}
		var expired, live int
		if err := s.DB().QueryRow(`SELECT count(*) FILTER (WHERE forget_at = 1), count(*) FILTER (WHERE forget_at = 9e15) FROM idempotency_keys`).Scan(&expired, &live); err != nil {
			t.Fatal(err)
		}
		if expired != want[i/32] || live != 200-i/(32*3) {
			t.Fatalf("%d expired rows and %d others after %d calls, want %d and %d", expired, live, i+1, want[i/32], 200-i/(32*3))
		}
	}
}

// SQLite deletes its log when nobody has the file open, and starts another. A sync
// must be of the one in use.
func TestSyncFollowsTheLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	var synced func() string
	syncLog := sqlitestore.SyncLog(&synced)
	for _, want := range []string{"first", "second"} {
		if err := errors.Join(os.RemoveAll(path), syncLog(path)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(want), 0o600); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := syncLog(path); err != nil {
				t.Fatal(err)
			}
			if got := synced(); got != want {
				t.Errorf("synced the %s log, want the %s", got, want)
			}
		}
	}
}

// A sync that has begun may miss a commit, so its caller needs the next one.
func TestLateCommitWaitsForItsOwnSync(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	began, end := make(chan struct{}), make(chan struct{})
	s.SetSync(func(string) error {
		began <- struct{}{}
		<-end
		return nil
	})
	acquire := func(key string) <-chan error {
		over := make(chan error, 1)
		go func() {
			_, err := s.Acquire(t.Context(), key, "fp", time.Minute, time.Hour)
			over <- err
		}()
		return over
	}
	first := acquire("first")
	<-began
	second := acquire("second")
	for {
		r, err := s.Lookup(t.Context(), "second")
		if err != nil {
			t.Fatal(err)
		}
		if r.State == idempotency.InFlight {
			break
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond) // it has committed, and now waits
	end <- struct{}{}
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	select {
	case <-began:
	case <-second:
		t.Fatal("told after a sync that began before the commit")
	}
	end <- struct{}{}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
}

// A duplicate that waits for a transaction must not hear of its commit before the
// disk has it.
func TestDuplicateOfTransactionWaitsForSync(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	ctx := t.Context()
	synced := make(chan struct{})
	var began atomic.Int64
	s.SetSync(func(string) error { began.Add(1); <-synced; return nil })
	_, tx, err := s.Begin(ctx, "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	told := make(chan idempotency.Record, 1)
	go func() {
		r, _, err := s.Begin(ctx, "k", "fp", time.Minute, time.Hour)
		if err != nil {
			t.Error(err)
		}
		told <- r
	}()
	time.Sleep(50 * time.Millisecond) // it has found nothing, and waits for its turn
	committed := make(chan error, 1)
	go func() { committed <- tx.Commit(ctx, []byte(`{}`)) }()
	select {
	case r := <-told:
		t.Errorf("told %v before the first sync was over", r.State)
	case <-time.After(100 * time.Millisecond):
	}
	if began.Load() == 0 {
		t.Error("no sync began")
	}
	close(synced)
	if err := <-committed; err != nil {
		t.Error(err)
	}
	if r := <-told; r.State != idempotency.Done {
		t.Errorf("the duplicate got %+v", r)
	}
}

// Changes share a transaction, but not their failures.
func TestOneChangeFailsAlone(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	ctx := t.Context()
	token := map[string]string{}
	keys := []string{"small", "big", "other"}
	for _, key := range keys {
		r, err := s.Acquire(ctx, key, "fp", time.Minute, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		token[key] = r.Token
	}
	var pages int
	if err := s.DB().QueryRow(`PRAGMA page_count`).Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(fmt.Sprint(`PRAGMA max_page_count = `, pages+20)); err != nil {
		t.Fatal(err)
	}
	conn, err := s.DB().Conn(ctx) // so that all three have to wait
	if err != nil {
		t.Fatal(err)
	}
	errs := map[string]chan error{}
	for _, key := range keys {
		result := []byte(`{}`)
		if key == "big" {
			result = make([]byte, 10<<20)
		}
		over := make(chan error, 1)
		errs[key] = over
		go func() { over <- s.Complete(ctx, key, token[key], result, time.Hour) }()
	}
	time.Sleep(50 * time.Millisecond)
	conn.Close()
	for _, key := range keys {
		err, want := <-errs[key], idempotency.Done
		if key == "big" {
			want = idempotency.InFlight
		}
		if (err != nil) != (key == "big") {
			t.Errorf("%s: %v", key, err)
		}
		if r, err := s.Lookup(ctx, key); err != nil || r.State != want {
			t.Errorf("%s: %v, want %v (%v)", key, r.State, want, err)
		}
	}
}

// A call that is told it did not get the key, as the store is closing, must not leave
// it taken.
func TestCloseDuringCalls(t *testing.T) {
	refused := 0
	for round := range 40 {
		path := filepath.Join(t.TempDir(), "keys.db")
		s := open(t, path)
		var wg sync.WaitGroup
		failed := make([]string, 32)
		for w := range failed {
			wg.Go(func() {
				for i := 0; failed[w] == ""; i++ {
					key := fmt.Sprint(w, "-", i)
					if _, err := s.Acquire(t.Context(), key, "fp", time.Minute, time.Hour); err != nil {
						failed[w] = key
					}
				}
			})
		}
		time.Sleep(time.Duration(round) * 500 * time.Microsecond)
		s.Close()
		wg.Wait()
		s = open(t, path)
		for _, key := range failed {
			refused++
			if r, err := s.Lookup(t.Context(), key); err != nil || r.State != idempotency.Free {
				t.Errorf("%s: %v (%v)", key, r.State, err)
			}
		}
		s.Close()
	}
	t.Logf("%d calls refused", refused)
}

func TestClosedStoreFails(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
	s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour); err == nil || ctx.Err() != nil {
		t.Errorf("Acquire: %v", err)
	}
	s.Close()
}

func BenchmarkStoreParallel(b *testing.B) {
	s := open(b, filepath.Join(b.TempDir(), "keys.db"))
	var n atomic.Int64
	b.SetParallelism(2)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := fmt.Sprint("k", n.Add(1))
			r, err := s.Acquire(b.Context(), key, "fp", time.Minute, time.Hour)
			if err != nil {
				b.Fatal(err)
			}
			if err := s.Complete(b.Context(), key, r.Token, []byte(`{}`), time.Hour); err != nil {
				b.Fatal(err)
			}
		}
	})
}
