// Package killtest kills real MCP servers in the middle of tool calls and
// counts what their tools did. It has only tests.
//
// The client is a real one too, on HTTP, behind a load balancer that sends it to
// a second server on the same store once the first is gone. A filestore has one
// process at a time, so there the second server starts when the first is gone.
package killtest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/internal/jcs"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestMain(m *testing.M) {
	if raw := os.Getenv(serverEnv); raw != "" {
		var cfg serverConfig
		if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
			panic(err)
		}
		if err := serve(cfg); err != nil {
			fmt.Fprintln(os.Stderr, "server:", err)
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

// TestKilledAtEachPoint kills the first server at each point of a call and lets
// the client retry on a second one.
func TestKilledAtEachPoint(t *testing.T) {
	type want struct {
		effects int
		unknown bool // the caller is told that the outcome is unknown
	}
	// What must happen, by tool and point. A Transactional or Repeatable tool
	// and one with a Check act once and say so, wherever the server dies. A
	// plain tool never acts twice; if the server died while it ran, the caller
	// is told that nobody knows.
	table := map[string]map[string]want{}
	for _, tool := range []string{"transfer", "charge", "letter", "mail"} {
		table[tool] = map[string]want{}
		for _, p := range points {
			table[tool][p] = want{effects: 1}
		}
	}
	table["mail"]["before-effect"] = want{effects: 0, unknown: true}
	table["mail"]["after-effect"] = want{effects: 1, unknown: true}

	stores(t, func(t *testing.T, store string) {
		for tool, byPoint := range table {
			for point, want := range byPoint {
				t.Run(tool+"/"+point, func(t *testing.T) {
					t.Parallel()
					w := newWorld(t, store)
					if !slices.Contains(w.tools(), tool) {
						t.Skip("a filestore has no transactions")
					}
					first := w.start(t, func(c *serverConfig) { c.KillAt = point })
					cs := connect(t, w.behind(t, first, nil), &patient)

					res, err := cs.CallTool(t.Context(), params(tool, "o1", ""))
					if !first.dead() {
						t.Fatal("the first server is still up")
					}
					unknown := errors.Is(err, idempotency.ErrOutcomeUnknown)
					if err != nil && !unknown || err == nil && res.IsError {
						t.Fatalf("%+v, %v", res, err)
					}
					if n := w.effects(t, tool, "o1"); n != want.effects || unknown != want.unknown {
						t.Fatalf("%d effects, unknown %v (%v); want %+v", n, unknown, err, want)
					}
				})
			}
		}
	})
}

// TestKilledWithoutLibrary shows that the test can see a duplicate: the same
// kills with blind retries and no Dedupe act twice.
func TestKilledWithoutLibrary(t *testing.T) {
	stores(t, func(t *testing.T, store string) {
		for _, tool := range []string{"transfer", "charge", "mail"} {
			t.Run(tool, func(t *testing.T) {
				t.Parallel()
				w := newWorld(t, store)
				if !slices.Contains(w.tools(), tool) {
					t.Skip("a filestore has no transactions")
				}
				off := func(c *serverConfig) { c.Unguarded = true }
				first := w.start(t, func(c *serverConfig) { off(c); c.KillAt = "after-effect" })
				b := w.behind(t, first, off)
				cs := connect(t, b, nil)
				if _, err := cs.CallTool(t.Context(), params(tool, "o1", "")); err == nil {
					t.Fatal("the first call got an answer")
				}
				b.wait(first) // or the balancer may still send the next call there
				if _, err := cs.CallTool(t.Context(), params(tool, "o1", "")); err != nil {
					t.Fatal(err)
				}
				if n := w.effects(t, tool, "o1"); n != 2 {
					t.Fatalf("%d effects, want the duplicate", n)
				}
			})
		}
	})
}

// TestRandomKills keeps killing and restarting the servers while clients work.
func TestRandomKills(t *testing.T) {
	stores(t, func(t *testing.T, store string) {
		w := newWorld(t, store)
		b := &balancer{spread: true, servers: []*process{w.start(t, nil)}}
		if store != "file" {
			b.servers = append(b.servers, w.start(t, nil))
		}
		cs := connect(t, b, &patient)

		stop := make(chan struct{})
		var killer sync.WaitGroup
		kills := 0
		killer.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				case <-time.After(time.Duration(50+rand.IntN(250)) * time.Millisecond):
				}
				b.mu.Lock()
				n := i % len(b.servers)
				p := b.servers[n]
				b.mu.Unlock()
				p.kill()
				kills++
				b.set(n, w.start(t, nil))
			}
		})

		tools := w.tools()
		const perTool, workers = 60, 12
		type outcome struct{ ok, unknown, lost, wrong int }
		var mu sync.Mutex
		got := map[string]*outcome{}
		for _, tool := range tools {
			got[tool] = &outcome{}
		}
		jobs := make(chan int)
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for i := range jobs {
					tool := tools[i%len(tools)]
					order := fmt.Sprintf("%s-%d", tool, i)
					res, err := cs.CallTool(context.Background(), params(tool, order, idempotency.NewKey()))
					n := w.effects(t, tool, order)
					mu.Lock()
					o := got[tool]
					switch {
					case n > 1:
						t.Errorf("%s acted %d times", order, n)
					case err == nil && !res.IsError && n == 1:
						o.ok++
					case err == nil:
						o.wrong++
						t.Errorf("%s: told %+v, but it acted %d times", order, res, n)
					case errors.Is(err, idempotency.ErrOutcomeUnknown):
						o.unknown++
						if u, _ := errors.AsType[*idempotency.OutcomeUnknownError](err); tool != "mail" && u.Reason != "attempts exhausted" {
							t.Errorf("%s: %v, though a retry could find out", order, err)
						}
					default:
						o.lost++
						if n != 0 {
							t.Errorf("%s: told %v, but it acted", order, err)
						}
					}
					mu.Unlock()
				}
			})
		}
		for i := range perTool * len(tools) {
			jobs <- i
			time.Sleep(15 * time.Millisecond) // or it is over before anyone is killed
		}
		close(jobs)
		wg.Wait()
		close(stop)
		killer.Wait()
		for _, tool := range tools {
			t.Logf("%-8s %+v", tool, *got[tool])
			if tool != "mail" && got[tool].ok < perTool*9/10 {
				t.Errorf("only %d of %d calls to %s succeeded", got[tool].ok, perTool, tool)
			}
		}
		t.Logf("%d servers killed", kills)
		if kills < 5 {
			t.Errorf("only %d kills", kills)
		}
	})
}

// TestLostResponseContract follows assertions A1 to A5 of the shared contract
// at github.com/zambodotdev/lost-response-test-contract (70688b4), with the
// server replaced after the lost response. It is not a run recorded there: the
// delay of A5 is not 24 hours but a restart.
func TestLostResponseContract(t *testing.T) {
	stores(t, func(t *testing.T, store string) {
		for _, tool := range []string{"transfer", "charge", "letter"} {
			t.Run(tool, func(t *testing.T) {
				w := newWorld(t, store)
				if !slices.Contains(w.tools(), tool) {
					t.Skip("a filestore has no transactions")
				}
				first := w.start(t, func(c *serverConfig) { c.KillAt = "before-response" })
				b := w.behind(t, first, nil)
				cs := connect(t, b, nil)
				ctx := t.Context()
				key := idempotency.NewKey()
				if _, err := cs.CallTool(ctx, params(tool, "o1", key)); err == nil {
					t.Fatal("the first response was not lost")
				}
				second := b.wait(first)
				check := func(cs *mcp.ClientSession) (digest string) {
					t.Helper()
					// A1, A4: an identical retry gets the first outcome.
					res, err := cs.CallTool(ctx, params(tool, "o1", key))
					if err != nil || res.Meta[idempotency.MetaStatus] != idempotency.StatusReplayed {
						t.Fatalf("identical retry: %+v, %v", res, err)
					}
					// A2, A4: one with another argument is refused by name.
					if _, err := cs.CallTool(ctx, params(tool, "o2", key)); err == nil || !strings.Contains(err.Error(), "already used with a different tool or arguments") {
						t.Fatalf("changed retry: %v", err)
					}
					if n := w.effects(t, tool, "o1") + w.effects(t, tool, "o2"); n != 1 {
						t.Fatalf("%d effects", n)
					}
					// A3: the key alone recovers the outcome and its digest.
					res, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: idempotency.StatusToolName, Arguments: map[string]any{"key": key}})
					if err != nil {
						t.Fatal(err)
					}
					raw, _ := json.Marshal(res.StructuredContent)
					var st idempotency.CallStatus
					if err := json.Unmarshal(raw, &st); err != nil || st.Status != "completed" {
						t.Fatalf("status %s, %v", raw, err)
					}
					canon, err := jcs.Transform(st.Result)
					if err != nil {
						t.Fatal(err)
					}
					if sum := sha256.Sum256(canon); hex.EncodeToString(sum[:]) != st.Digest {
						t.Fatalf("digest %s does not match the result %s", st.Digest, st.Result)
					}
					return st.Digest
				}
				before := check(cs)
				if store == "file" {
					second.kill()
				}
				// A5: and again after a restart, with a new client.
				after := check(connect(t, &balancer{servers: []*process{w.start(t, nil)}}, nil))
				if before != after {
					t.Fatalf("digest %s became %s", before, after)
				}
			})
		}
	})
}
