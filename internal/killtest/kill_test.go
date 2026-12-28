package killtest

import (
	"bufio"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/internal/jcs"
	"github.com/ashwingopalsamy/mcp-idempotency/postgresstore"
	"github.com/ashwingopalsamy/mcp-idempotency/sqlitestore"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// world is everything outside the servers: the provider and the database.
type world struct {
	cfg      serverConfig
	db       *sql.DB
	mu       sync.Mutex
	acts     map[string]int  // order -> times the provider acted
	keys     map[string]bool // keys the provider has seen
	provider *httptest.Server
}

func newWorld(t *testing.T, store string) *world {
	w := &world{acts: map[string]int{}, keys: map[string]bool{}}
	w.provider = httptest.NewServer(w)
	t.Cleanup(w.provider.Close)
	w.cfg = serverConfig{Store: store, Provider: w.provider.URL}
	switch store {
	case "file":
		w.cfg.DSN = filepath.Join(t.TempDir(), "keys")
	case "sqlite":
		w.cfg.DSN = filepath.Join(t.TempDir(), "keys.db")
		s, err := sqlitestore.Open(w.cfg.DSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		w.db = s.DB()
		w.exec(t, `CREATE TABLE transfers (order_id TEXT)`)
	case "postgres":
		w.cfg.DSN = os.Getenv("IDEMPOTENCY_TEST_POSTGRES")
		if w.cfg.DSN == "" {
			t.Skip("IDEMPOTENCY_TEST_POSTGRES is not set")
		}
		w.cfg.Table = fmt.Sprintf("kill_%d_%d", os.Getpid(), rand.Uint32())
		db, err := sql.Open("pgx", w.cfg.DSN)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		w.db = db
		schema, err := postgresstore.Schema(postgresstore.Options{Table: w.cfg.Table})
		if err != nil {
			t.Fatal(err)
		}
		w.exec(t, schema)
		w.exec(t, `CREATE TABLE `+w.cfg.Table+`_transfers (order_id text)`)
		t.Cleanup(func() { w.exec(t, `DROP TABLE `+w.cfg.Table+`, `+w.cfg.Table+`_transfers`) })
	}
	return w
}

func (w *world) exec(t *testing.T, stmt string) {
	t.Helper()
	if _, err := w.db.Exec(stmt); err != nil {
		t.Fatal(err)
	}
}

// ServeHTTP is the provider.
func (w *world) ServeHTTP(rw http.ResponseWriter, r *http.Request) {
	key, order := r.FormValue("key"), r.FormValue("order")
	w.mu.Lock()
	defer w.mu.Unlock()
	switch r.URL.Path {
	case "/charge":
		if key != "" && w.keys[key] {
			return // acts once per key
		}
		fallthrough
	case "/mail":
		w.keys[key] = true
		w.acts[order]++
	case "/sent":
		n := 0
		if w.keys[key] {
			n = 1
		}
		fmt.Fprintln(rw, n)
	}
}

// effects returns how often a tool acted on an order.
func (w *world) effects(t *testing.T, tool, order string) (n int) {
	t.Helper()
	if tool != "transfer" {
		w.mu.Lock()
		defer w.mu.Unlock()
		return w.acts[order]
	}
	table := "transfers"
	if w.cfg.Table != "" {
		table = w.cfg.Table + "_transfers"
	}
	// Orders are made by the tests.
	if err := w.db.QueryRow(`SELECT count(*) FROM ` + table + ` WHERE order_id = '` + order + `'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

type process struct {
	cmd   *exec.Cmd
	addr  string
	stdin io.Closer
	done  chan struct{} // closed once the process is gone
}

func (w *world) start(t testing.TB, change func(*serverConfig)) *process {
	t.Helper()
	cfg := w.cfg
	if change != nil {
		change(&cfg)
	}
	raw, _ := json.Marshal(cfg)
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), serverEnv+"="+string(raw))
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	line, err := bufio.NewReader(out).ReadString('\n')
	if err != nil {
		t.Fatalf("server did not start: %v", err)
	}
	p := &process{cmd: cmd, addr: strings.TrimSpace(line), stdin: stdin, done: make(chan struct{})}
	go func() { cmd.Wait(); close(p.done) }()
	t.Cleanup(p.kill)
	return p
}

func (p *process) kill() {
	p.cmd.Process.Kill() // SIGKILL
	<-p.done
}

// behind returns a balancer for a first server and the one that takes over.
func (w *world) behind(t testing.TB, first *process, change func(*serverConfig)) *balancer {
	t.Helper()
	if w.cfg.Store != "file" {
		return &balancer{servers: []*process{first, w.start(t, change)}}
	}
	b := &balancer{servers: []*process{first}}
	started := make(chan struct{})
	go func() {
		defer close(started)
		select {
		case <-first.done:
			b.set(0, w.start(t, change))
		case <-t.Context().Done():
		}
	}()
	t.Cleanup(func() { <-started })
	return b
}

// tools returns those that work with the store.
func (w *world) tools() []string {
	if w.db == nil {
		return []string{"charge", "letter", "mail"}
	}
	return []string{"transfer", "charge", "letter", "mail"}
}

func (p *process) dead() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// balancer sends requests to the first server that is up, and answers 502
// for one that died with a request in hand, as load balancers do.
type balancer struct {
	mu      sync.Mutex
	servers []*process
	next    atomic.Int64
	spread  bool // round robin instead
}

func (b *balancer) set(i int, p *process) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.servers[i] = p
}

// wait returns the server that took over from first.
func (b *balancer) wait(first *process) *process {
	<-first.done
	for {
		b.mu.Lock()
		p := b.servers[len(b.servers)-1]
		b.mu.Unlock()
		if p != first {
			return p
		}
		time.Sleep(time.Millisecond)
	}
}

func (b *balancer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.mu.Lock()
	var up []*process
	for _, p := range b.servers {
		if !p.dead() {
			up = append(up, p)
		}
	}
	b.mu.Unlock()
	if len(up) == 0 {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	p := up[0]
	if b.spread {
		p = up[int(b.next.Add(1))%len(up)]
	}
	(&httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme, pr.Out.URL.Host = "http", p.addr
			pr.Out.Host = p.addr
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) { w.WriteHeader(http.StatusBadGateway) },
		ErrorLog:     quiet,
	}).ServeHTTP(w, r)
}

// connect returns a session through the balancer, with tools listed.
func connect(t testing.TB, b *balancer, retry *idempotency.RetryOptions) *mcp.ClientSession {
	t.Helper()
	front := httptest.NewServer(b)
	t.Cleanup(front.Close)
	client := mcp.NewClient(&mcp.Implementation{Name: "agent", Version: "1"}, nil)
	if retry != nil {
		client.AddSendingMiddleware(idempotency.Retry(*retry))
	}
	cs, err := client.Connect(context.Background(), &mcp.StreamableClientTransport{
		Endpoint: front.URL, DisableStandaloneSSE: true, MaxRetries: -1,
		HTTPClient: &http.Client{Transport: caller{}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cs.Close() })
	if _, err := cs.ListTools(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	return cs
}

type caller struct{}

func (caller) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("X-Caller", "alice")
	return http.DefaultTransport.RoundTrip(r)
}

// patient retries for longer than a lease takes to lapse.
var patient = idempotency.RetryOptions{MaxAttempts: 30, BaseDelay: 20 * time.Millisecond, MaxDelay: 150 * time.Millisecond}

func params(tool, order, key string) *mcp.CallToolParams {
	p := &mcp.CallToolParams{Name: tool, Arguments: map[string]any{"id": order}}
	if key != "" {
		p.Meta = mcp.Meta{idempotency.MetaKey: key}
	}
	return p
}

func stores(t *testing.T, fn func(t *testing.T, store string)) {
	for _, s := range []string{"file", "sqlite", "postgres"} {
		t.Run(s, func(t *testing.T) { t.Parallel(); fn(t, s) })
	}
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

var quiet = log.New(io.Discard, "", 0)
