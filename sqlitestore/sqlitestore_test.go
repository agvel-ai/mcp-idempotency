package sqlitestore_test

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
	"testing"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/sqlitestore"
	"github.com/ashwingopalsamy/mcp-idempotency/storetest"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func open(t testing.TB, path string) *sqlitestore.Store {
	t.Helper()
	s, err := sqlitestore.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) idempotency.Store {
		return open(t, filepath.Join(t.TempDir(), "keys #1?.db"))
	})
}

// Two stores on one file lock each other out as two processes would.
func TestSharedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.db")
	stores := []*sqlitestore.Store{open(t, path), open(t, path)}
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
	s := open(t, filepath.Join(t.TempDir(), "keys.db"))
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

const lease = 300 * time.Millisecond

// call sends one keyed tools/call through Dedupe on the store at path. The
// tool appends a line to effects, then runs after.
func call(s *sqlitestore.Store, effects, key string, after func()) (mcp.Result, error) {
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
		s := open(t, filepath.Join(dir, "keys.db"))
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

	s := open(t, filepath.Join(dir, "keys.db"))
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

func BenchmarkStore(b *testing.B) {
	s := open(b, filepath.Join(b.TempDir(), "keys.db"))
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

// Several servers starting at once on a new file must all open it.
func TestConcurrentFirstOpen(t *testing.T) {
	const env = "SQLITESTORE_TEST_OPEN"
	if path := os.Getenv(env); path != "" {
		open(t, path)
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
	s := open(t, path)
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
	s := open(t, path)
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

func TestFilesArePrivate(t *testing.T) {
	dir := t.TempDir()
	open(t, filepath.Join(dir, "keys.db"))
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
	if s, err := sqlitestore.Open(link); err == nil {
		s.Close()
		t.Error("opened a link to nothing")
	}
}
