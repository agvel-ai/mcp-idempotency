package killtest

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/filestore"
	"github.com/agvel-ai/mcp-idempotency/postgresstore"
	"github.com/agvel-ai/mcp-idempotency/sqlitestore"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// serverConfig is what the parent tells a server process, as JSON in the
// environment.
type serverConfig struct {
	Store     string // "file", "sqlite" or "postgres"
	DSN       string // directory, file, or URL
	Table     string // of the store, for postgres
	Provider  string // base URL of the outside world
	KillAt    string // the point at which the process kills itself
	Unguarded bool   // leave Dedupe out
}

const (
	serverEnv = "KILLTEST_SERVER"
	lease     = 600 * time.Millisecond
)

// Points at which a server can be killed.
var points = []string{"before-claim", "before-effect", "after-effect", "before-response"}

func (c serverConfig) open() (idempotency.Store, *sql.DB, error) {
	switch c.Store {
	case "file":
		s, err := filestore.Open(c.DSN)
		return s, nil, err
	case "sqlite":
		s, err := sqlitestore.Open(c.DSN)
		if err != nil {
			return nil, nil, err
		}
		return s, s.DB(), nil
	}
	db, err := sql.Open("pgx", c.DSN)
	if err != nil {
		return nil, nil, err
	}
	s, err := postgresstore.New(db, postgresstore.Options{Table: c.Table})
	return s, db, err
}

// insertTransfer writes one effect in the store's database.
func (c serverConfig) insertTransfer() string {
	if c.Store == "sqlite" {
		return `INSERT INTO transfers (order_id) VALUES (?)`
	}
	return `INSERT INTO ` + c.Table + `_transfers (order_id) VALUES ($1)`
}

// scope trusts a header, as a server behind an authenticating proxy would.
func scope(_ context.Context, req *mcp.CallToolRequest) string {
	if req.Extra == nil {
		return ""
	}
	return req.Extra.Header.Get("X-Caller")
}

type order struct {
	ID string `json:"id"`
}

type receipt struct {
	Order string `json:"order"`
	// Run differs between two runs of the tool, so a replay shows.
	Run string `json:"run"`
}

func serve(cfg serverConfig) error {
	store, db, err := cfg.open()
	if err != nil {
		return err
	}
	die := func(point string) {
		if cfg.KillAt == point {
			syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		}
	}
	provider := func(ctx context.Context, path, key, id string) (string, error) {
		q := url.Values{"key": {key}, "order": {id}}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.Provider+path+"?"+q.Encode(), nil)
		if err != nil {
			return "", err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return "", err
		}
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		if err == nil && res.StatusCode != http.StatusOK {
			err = errors.New(res.Status)
		}
		return string(b), err
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "killtest", Version: "1"}, nil)
	add := func(name string, act func(ctx context.Context, id string) error) {
		mcp.AddTool(srv, &mcp.Tool{Name: name}, func(ctx context.Context, _ *mcp.CallToolRequest, in order) (*mcp.CallToolResult, receipt, error) {
			die("before-effect")
			if err := act(ctx, in.ID); err != nil {
				return nil, receipt{}, err
			}
			die("after-effect")
			return nil, receipt{Order: in.ID, Run: fmt.Sprint(os.Getpid(), "-", time.Now().UnixNano())}, nil
		})
	}
	// transfer writes to the store's own database, if there is one.
	effects := map[string]idempotency.Effect{"charge": idempotency.Repeatable}
	if db != nil {
		effects["transfer"] = idempotency.Transactional
	}
	add("transfer", func(ctx context.Context, id string) error {
		var err error
		if tx := idempotency.TxFromContext(ctx); tx != nil {
			_, err = tx.ExecContext(ctx, cfg.insertTransfer(), id)
		} else {
			_, err = db.ExecContext(ctx, cfg.insertTransfer(), id)
		}
		return err
	})
	// charge goes to a provider that acts once per key.
	add("charge", func(ctx context.Context, id string) error {
		_, err := provider(ctx, "/charge", idempotency.KeyFromContext(ctx), id)
		return err
	})
	// mail goes to a provider that acts on every request.
	add("mail", func(ctx context.Context, id string) error {
		_, err := provider(ctx, "/mail", idempotency.KeyFromContext(ctx), id)
		return err
	})
	// letter does too, but the provider can be asked about it.
	add("letter", func(ctx context.Context, id string) error {
		_, err := provider(ctx, "/mail", idempotency.KeyFromContext(ctx), id)
		return err
	})
	srv.AddTool(idempotency.StatusTool(store, scope))

	if !cfg.Unguarded {
		srv.AddReceivingMiddleware(idempotency.Dedupe(store, idempotency.DedupeOptions{
			Scope:        scope,
			Covers:       func(tool string) bool { return tool != idempotency.StatusToolName },
			Effects:      effects,
			Lease:        lease,
			InFlightWait: 200 * time.Millisecond,
			Check:        checkLetter(provider),
		}))
	}
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != "tools/call" {
				return next(ctx, method, req)
			}
			die("before-claim")
			res, err := next(ctx, method, req)
			die("before-response")
			return res, err
		}
	})

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	fmt.Println(l.Addr())
	go func() { // die with the parent
		io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}()
	return http.Serve(l, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
}

// checkLetter asks the provider whether a letter went out. Mail has no such
// question, so nothing is known about it.
func checkLetter(provider func(ctx context.Context, path, key, id string) (string, error)) func(context.Context, *mcp.CallToolRequest, idempotency.CallInfo) (idempotency.Verdict, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, info idempotency.CallInfo) (idempotency.Verdict, error) {
		if req.Params.Name != "letter" {
			return idempotency.Verdict{}, nil
		}
		sent, err := provider(ctx, "/sent", info.Key, "")
		switch {
		case err != nil:
			return idempotency.Verdict{}, err
		case strings.TrimSpace(sent) == "0":
			return idempotency.Verdict{Finding: idempotency.DidNotHappen}, nil
		}
		return idempotency.Verdict{Finding: idempotency.Happened, Result: &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "sent before"}}}}, nil
	}
}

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

var quiet = log.New(io.Discard, "", 0)
