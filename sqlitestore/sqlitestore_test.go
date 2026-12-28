package sqlitestore

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/storetest"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) idempotency.Store {
		return openStore(t, filepath.Join(t.TempDir(), "keys #1?.db"))
	})
}

// Several servers starting at once on a new file must all open it.
func TestConcurrentFirstOpen(t *testing.T) {
	const env = "SQLITESTORE_TEST_OPEN"
	if path := os.Getenv(env); path != "" {
		openStore(t, path)
		return
	}
	for round := range 8 {
		path := filepath.Join(t.TempDir(), fmt.Sprint(round, ".db"))
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				cmd := exec.Command(os.Args[0], "-test.run=^TestConcurrentFirstOpen$")
				cmd.Env = append(os.Environ(), env+"="+path)
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Errorf("%v: %s", err, out)
				}
			})
		}
		wg.Wait()
	}
}

func TestFilesArePrivate(t *testing.T) {
	dir := t.TempDir()
	openStore(t, filepath.Join(dir, "keys.db"))
	files, err := os.ReadDir(dir)
	if err != nil || len(files) == 0 {
		t.Fatal(files, err)
	}
	for _, f := range files {
		if fi, err := f.Info(); err != nil || (runtime.GOOS != "windows" && fi.Mode().Perm() != 0o600) {
			t.Errorf("%s: %v, %v", f.Name(), fi.Mode(), err)
		}
	}
	link := filepath.Join(dir, "link.db")
	if err := os.Symlink(filepath.Join(dir, "missing.db"), link); err != nil {
		t.Skip(err)
	}
	if s, err := Open(link); err == nil {
		s.Close()
		t.Error("opened a link to nothing")
	}
}

// Two stores on one file lock each other out as two processes would.
func TestSharedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	stores := []*Store{openStore(t, path), openStore(t, path)}
	const keys, callers = 20, 8
	var mu sync.Mutex
	winners := map[string]int{}
	fences := map[uint64]bool{}
	var wg sync.WaitGroup
	for k := range keys {
		for c := range callers {
			wg.Go(func() {
				key := fmt.Sprint("k", k)
				r, err := stores[c%2].Acquire(t.Context(), key, "fp", time.Minute, time.Hour)
				if err != nil {
					t.Error(err)
					return
				}
				if r.State == idempotency.Acquired {
					mu.Lock()
					winners[key]++
					fences[r.Fence] = true
					mu.Unlock()
				}
			})
		}
	}
	wg.Wait()
	for k, n := range winners {
		if n != 1 {
			t.Errorf("%d callers acquired %s", n, k)
		}
	}
	if len(winners) != keys || len(fences) != keys {
		t.Errorf("%d keys won with %d distinct fences, want %d of each", len(winners), len(fences), keys)
	}
}

// A Complete that reports an error must not have stored anything, or a retry
// of it would be told another call took the key.
func TestFailedCompleteStoresNothing(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "keys.db"))
	bg := t.Context()
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 40 {
				key := fmt.Sprint(w, "-", i)
				r, err := s.Acquire(bg, key, "fp", time.Minute, time.Hour)
				if err != nil {
					t.Error(err)
					return
				}
				ctx, cancel := context.WithTimeout(bg, time.Duration(10+i)*time.Millisecond)
				err = s.Complete(ctx, key, r.Token, []byte(`{}`), time.Hour)
				cancel()
				if err == nil {
					continue
				}
				if r, _ := s.Acquire(bg, key, "fp", time.Minute, time.Hour); r.State != idempotency.InFlight {
					t.Errorf("Complete failed with %v, yet the key is %v", err, r.State)
				}
			}
		})
	}
	wg.Wait()
}

// hold takes the file's write lock, as another process would, for d.
func hold(t *testing.T, path string, d time.Duration) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	conn, err := db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(t.Context(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(d, func() { conn.ExecContext(context.Background(), "ROLLBACK"); conn.Close() })
}

func TestWaitForLockEndsWithContext(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	s := openStore(t, path)
	r, err := s.Acquire(t.Context(), "held", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	hold(t, path, 2*time.Second)
	for name, op := range map[string]func(context.Context) error{
		"Acquire": func(ctx context.Context) error {
			_, err := s.Acquire(ctx, "new", "fp", time.Minute, time.Hour)
			return err
		},
		"Extend":   func(ctx context.Context) error { return s.Extend(ctx, "held", r.Token, time.Minute) },
		"Complete": func(ctx context.Context) error { return s.Complete(ctx, "held", r.Token, nil, time.Minute) },
		"Release":  func(ctx context.Context) error { return s.Release(ctx, "held", r.Token) },
	} {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		start := time.Now()
		if err := op(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("%s: %v, want deadline exceeded", name, err)
		}
		if d := time.Since(start); d > time.Second {
			t.Errorf("%s returned after %v", name, d)
		}
		cancel()
	}
	// Whoever only waits for the holder needs no lock.
	if got, err := s.Acquire(t.Context(), "held", "fp", time.Minute, time.Hour); err != nil || got.State != idempotency.InFlight {
		t.Errorf("duplicate: %+v, %v", got, err)
	}
}

// A lease or a TTL starts when it is written, not when the wait to write
// began.
func TestTimesStartUnderLock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	s := openStore(t, path)
	r, err := s.Acquire(t.Context(), "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	hold(t, path, 600*time.Millisecond)
	if err := s.Extend(t.Context(), "k", r.Token, 400*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Acquire(t.Context(), "k", "fp", time.Minute, time.Hour); err != nil || got.State != idempotency.InFlight {
		t.Errorf("after Extend: %+v, %v", got, err)
	}
	hold(t, path, 600*time.Millisecond)
	if err := s.Complete(t.Context(), "k", r.Token, []byte(`{}`), 400*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if got, err := s.Acquire(t.Context(), "k", "fp", time.Minute, time.Hour); err != nil || got.State != idempotency.Done {
		t.Errorf("after Complete: %+v, %v", got, err)
	}
}

func TestExpiredRowsAreSwept(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "keys.db"))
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

const lease = 300 * time.Millisecond

// call sends one keyed tools/call through Dedupe on the store at path. The
// tool appends a line to effects, then runs after.
func call(s *Store, effects, key string, after func()) (mcp.Result, error) {
	h := idempotency.Dedupe(s, idempotency.DedupeOptions{Scope: idempotency.SingleTenant, Lease: lease, InFlightWait: 5 * time.Second})(
		func(context.Context, string, mcp.Request) (mcp.Result, error) {
			f, err := os.OpenFile(effects, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
			if err != nil {
				return nil, err
			}
			fmt.Fprintln(f, key)
			f.Close()
			after()
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done " + key}}}, nil
		})
	return h(context.Background(), "tools/call", &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{
		Name: "charge", Arguments: json.RawMessage(`{}`), Meta: mcp.Meta{idempotency.MetaKey: key}}})
}

// A server process finishes one call, acts on a second and is killed before
// it can store that result. A new process on the same file must replay the
// first and must not run the second again.
func TestKilledProcess(t *testing.T) {
	if dir := os.Getenv("SQLITESTORE_VICTIM"); dir != "" {
		s := openStore(t, filepath.Join(dir, "keys.db"))
		effects := filepath.Join(dir, "effects")
		if _, err := call(s, effects, "finished", func() {}); err != nil {
			t.Fatal(err)
		}
		call(s, effects, "interrupted", func() {
			fmt.Println("acted")
			select {} // until killed
		})
		return
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestKilledProcess$")
	cmd.Env = append(os.Environ(), "SQLITESTORE_VICTIM="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	line, err := bufio.NewReader(out).ReadString('\n')
	if line != "acted\n" {
		t.Fatalf("victim said %q, %v", line, err)
	}
	cmd.Process.Kill()
	cmd.Wait()

	s := openStore(t, filepath.Join(dir, "keys.db"))
	effects := filepath.Join(dir, "effects")
	res, err := call(s, effects, "finished", func() {})
	if err != nil {
		t.Fatal(err)
	}
	if st := res.(*mcp.CallToolResult).Meta[idempotency.MetaStatus]; st != idempotency.StatusReplayed {
		t.Errorf("finished call: status %v, want replayed", st)
	}
	_, err = call(s, effects, "interrupted", func() {})
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != idempotency.CodeOutcomeUnknown {
		t.Errorf("interrupted call: %v, want outcome unknown", err)
	}
	if b, _ := os.ReadFile(effects); !bytes.Equal(b, []byte("finished\ninterrupted\n")) {
		t.Errorf("effects %q, want each once", b)
	}
}

// A call that is told it did not get the key, as the store is closing, must not leave
// it taken.
func TestCloseDuringCalls(t *testing.T) {
	refused := 0
	for round := range 40 {
		path := filepath.Join(t.TempDir(), "keys.db")
		s := openStore(t, path)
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
		s = openStore(t, path)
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
	s := openStore(t, filepath.Join(t.TempDir(), "keys.db"))
	s.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour); err == nil || ctx.Err() != nil {
		t.Errorf("Acquire: %v", err)
	}
	s.Close()
}

func BenchmarkStore(b *testing.B) {
	s := openStore(b, filepath.Join(b.TempDir(), "keys.db"))
	ctx := b.Context()
	i := 0
	for b.Loop() {
		i++
		key := fmt.Sprint("k", i)
		r, err := s.Acquire(ctx, key, "fp", time.Minute, time.Hour)
		if err != nil {
			b.Fatal(err)
		}
		if err := s.Complete(ctx, key, r.Token, []byte(`{}`), time.Hour); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreParallel(b *testing.B) {
	s := openStore(b, filepath.Join(b.TempDir(), "keys.db"))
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
