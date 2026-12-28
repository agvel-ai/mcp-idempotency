package sqlitestore_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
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
				r, err := stores[c%2].Acquire(context.Background(), key, "fp", time.Minute)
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
	bg := context.Background()
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 40 {
				key := fmt.Sprint(w, "-", i)
				r, err := s.Acquire(bg, key, "fp", time.Minute)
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
				if r, _ := s.Acquire(bg, key, "fp", time.Minute); r.State != idempotency.InFlight {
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
	var we *jsonrpc.Error
	if !errors.As(err, &we) || we.Code != idempotency.CodeOutcomeUnknown {
		t.Errorf("interrupted call: %v, want outcome unknown", err)
	}
	if b, _ := os.ReadFile(effects); !bytes.Equal(b, []byte("finished\ninterrupted\n")) {
		t.Errorf("effects %q, want each once", b)
	}
}

func BenchmarkStore(b *testing.B) {
	s := open(b, filepath.Join(b.TempDir(), "keys.db"))
	ctx := context.Background()
	i := 0
	for b.Loop() {
		i++
		key := fmt.Sprint("k", i)
		r, err := s.Acquire(ctx, key, "fp", time.Minute)
		if err != nil {
			b.Fatal(err)
		}
		if err := s.Complete(ctx, key, r.Token, []byte(`{}`), time.Hour); err != nil {
			b.Fatal(err)
		}
	}
}
