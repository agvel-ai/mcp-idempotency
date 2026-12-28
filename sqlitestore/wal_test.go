package sqlitestore

import (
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
)

// Whatever a caller has been told must still be so after a power cut, which
// leaves only what was synced.
func TestPowerCut(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	s := openStore(t, path)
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
	s.log.syncFile = func(path string) error {
		log, err := os.ReadFile(path)
		time.Sleep(2 * time.Millisecond) // in which nobody may be told what is in log
		mu.Lock()
		defer mu.Unlock()
		cuts = append(cuts, cut{disk, maps.Clone(told)})
		disk = log
		return err
	}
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
		restarted := openStore(t, after)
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
	s := openStore(t, filepath.Join(t.TempDir(), "keys.db"))
	var syncs atomic.Int64
	s.log.syncFile = func(string) error { syncs.Add(1); time.Sleep(10 * time.Millisecond); return nil }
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

// A sync that has begun may miss a commit, so its caller needs the next one.
func TestLateCommitWaitsForItsOwnSync(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "keys.db"))
	began, end := make(chan struct{}), make(chan struct{})
	s.log.syncFile = func(string) error {
		began <- struct{}{}
		<-end
		return nil
	}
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

// Another process may see that a call is done before that is on disk. It must not
// say so any earlier, or a power cut could take it back.
func TestDoneIsSyncedBeforeAnyoneIsTold(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	a, b := openStore(t, path), openStore(t, path)
	ctx := t.Context()
	r, err := a.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	committed, diskIsBack := make(chan struct{}), make(chan struct{})
	a.log.syncFile = func(string) error { close(committed); <-diskIsBack; return nil }
	var syncs atomic.Int64
	b.log.syncFile = func(string) error { syncs.Add(1); return nil }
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
	s := openStore(t, filepath.Join(t.TempDir(), "keys.db"))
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
	s.log.syncFile = func(string) error {
		if fail {
			return failure
		}
		return nil
	}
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

// SQLite deletes its log when nobody has the file open, and starts another. A sync
// must be of the one in use.
func TestSyncFollowsTheLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	log := new(logFile)
	defer log.close()
	synced := func() string { // what is in the file that it last synced
		b := make([]byte, 100)
		n, _ := log.f.ReadAt(b, 0)
		return string(b[:n])
	}
	for _, want := range []string{"first", "second"} {
		if err := errors.Join(os.RemoveAll(path), log.sync(path)); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(want), 0o600); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := log.sync(path); err != nil {
				t.Fatal(err)
			}
			if got := synced(); got != want {
				t.Errorf("synced the %s log, want the %s", got, want)
			}
		}
	}
}
