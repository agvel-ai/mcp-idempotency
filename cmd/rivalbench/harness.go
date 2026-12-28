package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Times are scaled 1:100 so a run takes seconds: 1ms here stands for 100ms
// in a real deployment. Every rival's default duration is scaled the same way.
func scaled(real time.Duration) time.Duration { return real / 100 }

// Harness-only _meta fields. None of the modelled libraries reads them.
const (
	metaIntent = "x-bench-intent" // the logical call (intent) a request serves
	metaTenant = "x-bench-tenant" // stands in for the caller's auth identity
	metaCrash  = "x-bench-crash"  // this attempt's server process dies after the effect
	metaKey    = "idempotency-key"
	// set by a model on a result or error data that explicitly tells the
	// caller the outcome may have happened (in progress, uncertain, unknown)
	metaUnknown = "x-bench-unknown"
)

var (
	errDropped = errors.New("fault: request dropped before the server")
	errLost    = errors.New("fault: response lost after the server ran the call")
)

type chargeIn struct {
	Order  string `json:"order"`
	Amount int64  `json:"amount"`
}

// ledger counts effects per intent.
type ledger struct {
	mu sync.Mutex
	n  map[string]int
}

func (l *ledger) add(intent string) {
	l.mu.Lock()
	l.n[intent]++
	l.mu.Unlock()
}

func (l *ledger) get(intent string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.n[intent]
}

type scenario struct {
	name      string
	drop      float64 // request dropped before the server
	lose      float64 // response lost after the server ran
	crash     float64 // server process dies after the effect, before bookkeeping
	durable   bool    // with crash: the dedupe store survives the restart
	slowP     float64 // chance an execution is slow
	slow      time.Duration
	fast      time.Duration
	attemptTO time.Duration // client per-attempt timeout (0 = none)
	shape     string        // job shape: single, dupconc, keyreuse, tenants, twin
}

// faultMW is the innermost client middleware: one seeded roll per attempt.
type faultMW struct {
	sc  scenario
	mu  sync.Mutex
	rng *rand.Rand
}

func (f *faultMW) roll() (drop, lose, crash bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, b, c := f.rng.Float64(), f.rng.Float64(), f.rng.Float64()
	switch {
	case a < f.sc.drop:
		return true, false, false
	case c < f.sc.crash:
		return false, false, true
	case b < f.sc.lose:
		return false, true, false
	}
	return false, false, false
}

func (f *faultMW) mw(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		if method != "tools/call" {
			return next(ctx, method, req)
		}
		drop, lose, crash := f.roll()
		if drop {
			return nil, errDropped
		}
		if crash {
			req = withMeta(req, metaCrash, true)
		}
		res, err := next(ctx, method, req)
		if (lose || crash) && err == nil {
			return nil, errLost
		}
		if crash {
			return nil, errLost
		}
		return res, err
	}
}

// withMeta returns a copy of a tools/call request with one _meta field set.
func withMeta(req mcp.Request, k string, v any) mcp.Request {
	p, _ := req.GetParams().(*mcp.CallToolParams)
	if p == nil {
		return req
	}
	cp := *p
	m := mcp.Meta{}
	maps.Copy(m, p.Meta)
	m[k] = v
	cp.Meta = m
	cs, _ := req.GetSession().(*mcp.ClientSession)
	return &mcp.ClientRequest[mcp.Params]{Session: cs, Params: &cp, ID: req.GetID()}
}

// callOutcome is the caller's view of one logical call.
type callOutcome struct {
	intent string
	class  string // ok, unknown, failed
	own    bool   // for ok: the result echoes this call's intent
}

func classify(intent string, res *mcp.CallToolResult, err error) callOutcome {
	o := callOutcome{intent: intent}
	if err != nil {
		o.class = "failed"
		we, isRPC := errors.AsType[*jsonrpc.Error](err)
		if errors.Is(err, idempotency.ErrOutcomeUnknown) || isRPC && strings.Contains(string(we.Data), metaUnknown) {
			o.class = "unknown"
		}
		return o
	}
	if res.IsError {
		if v, _ := res.Meta[metaUnknown].(bool); v {
			o.class = "unknown"
		} else {
			o.class = "failed"
		}
		return o
	}
	o.class = "ok"
	for _, c := range res.Content {
		if t, ok := c.(*mcp.TextContent); ok && t.Text == "charged intent="+intent {
			o.own = true
		}
	}
	return o
}

type metrics struct {
	calls, ok, wrong, dup, falseFail, unknown, failed, missing int
	sends                                                      int64
}

func (m *metrics) add(o metrics) {
	m.calls += o.calls
	m.ok += o.ok
	m.wrong += o.wrong
	m.dup += o.dup
	m.falseFail += o.falseFail
	m.unknown += o.unknown
	m.failed += o.failed
	m.missing += o.missing
	m.sends += o.sends
}

type call struct {
	session int // 0 = tenant A, 1 = tenant B
	intent  string
	args    chargeIn
	key     string // explicit caller key ("" = strategy default)
}

// job is a group of logical calls: sequential, or concurrent if conc.
type job struct {
	conc  bool
	calls []call
}

func jobs(sc scenario, n int) []job {
	var js []job
	for i := range n {
		switch sc.shape {
		case "single":
			js = append(js, job{calls: []call{{intent: fmt.Sprintf("o%d", i), args: chargeIn{fmt.Sprintf("o%d", i), 1250}}}})
		case "dupconc": // two callers, same logical call, same key, at once
			c := call{intent: fmt.Sprintf("b%d", i), args: chargeIn{fmt.Sprintf("b%d", i), 1250}, key: fmt.Sprintf("kb-%d", i)}
			js = append(js, job{conc: true, calls: []call{c, c}})
		case "keyreuse": // a caller bug: second call reuses the first one's key
			k := fmt.Sprintf("ke-%d", i)
			js = append(js, job{calls: []call{
				{intent: fmt.Sprintf("eA%d", i), args: chargeIn{fmt.Sprintf("eA%d", i), 100}, key: k},
				{intent: fmt.Sprintf("eB%d", i), args: chargeIn{fmt.Sprintf("eB%d", i), 200}, key: k},
			}})
		case "tenants": // two tenants, same key, same arguments (order ids are per tenant)
			k := fmt.Sprintf("kf-%d", i)
			a := chargeIn{fmt.Sprintf("order-%d", i), 100}
			js = append(js, job{calls: []call{
				{session: 0, intent: fmt.Sprintf("fA%d", i), args: a, key: k},
				{session: 1, intent: fmt.Sprintf("fB%d", i), args: a, key: k},
			}})
		case "twin": // two intended calls with identical arguments, no caller key
			a := chargeIn{fmt.Sprintf("g%d", i), 100}
			js = append(js, job{calls: []call{
				{intent: fmt.Sprintf("g%da", i), args: a},
				{intent: fmt.Sprintf("g%db", i), args: a},
			}})
		}
	}
	return js
}

// run executes one strategy on one scenario with one seed: an in-memory MCP
// server, the same seeded fault stream for every strategy, and scoring from
// the caller's side.
func run(st strategy, sc scenario, n, workers int, seed uint64) (metrics, error) {
	ctx := context.Background()
	l := &ledger{n: map[string]int{}}
	env := &serverEnv{sc: sc, rng: rand.New(rand.NewPCG(seed, 0xabcdef))}
	srv := newServer(st, env, l)
	if env.onClose != nil {
		defer env.onClose()
	}

	sessions := 1
	if sc.shape == "tenants" {
		sessions = 2
	}
	var sends atomic.Int64
	count := func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/call" {
				sends.Add(1)
			}
			return next(ctx, method, req)
		}
	}
	fm := &faultMW{sc: sc, rng: rand.New(rand.NewPCG(seed, seed^0x5851f42d4c957f2d))}
	var css []*mcp.ClientSession
	for range sessions {
		var mws []mcp.Middleware
		if st.client != nil {
			mws = append(mws, st.client(sc, seed))
		}
		// The strategy goes outside the counter and the injector, so every
		// attempt is counted and rolls its own fault.
		cs, closeSession, err := connect(ctx, srv, append(mws, count, fm.mw)...)
		if err != nil {
			return metrics{}, err
		}
		defer closeSession()
		css = append(css, cs)
	}

	var timeout time.Duration
	if !st.ownTimeout {
		timeout = sc.attemptTO
	}
	outs := runJobs(jobs(sc, n), workers, func(c call) callOutcome {
		return charge(ctx, css[c.session], c, timeout)
	})
	time.Sleep(scaled(2 * time.Second)) // let cancelled handlers finish

	m := score(outs, l)
	m.sends = sends.Load()
	return m, nil
}

// newServer builds the server with the "charge" tool behind the strategy's
// server-side model, if it has one.
func newServer(st strategy, env *serverEnv, l *ledger) *mcp.Server {
	caps := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	srv := mcp.NewServer(&mcp.Implementation{Name: "payments"}, &mcp.ServerOptions{Capabilities: caps})
	mcp.AddTool(srv, &mcp.Tool{Name: "charge", Annotations: &mcp.ToolAnnotations{DestructiveHint: new(true)}},
		func(ctx context.Context, req *mcp.CallToolRequest, in chargeIn) (*mcp.CallToolResult, any, error) {
			intent, _ := req.Params.Meta[metaIntent].(string)
			l.add(intent) // the side effect happens first
			if c, _ := req.Params.Meta[metaCrash].(bool); c && env.onCrash != nil {
				env.onCrash(req) // the process dies here, before any bookkeeping
			}
			if d := env.latency(); d > 0 {
				t := time.NewTimer(d)
				select {
				case <-ctx.Done():
					t.Stop()
					return nil, nil, ctx.Err() // handler honours cancellation
				case <-t.C:
				}
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "charged intent=" + intent}}}, nil, nil
		})
	if st.server != nil {
		srv.AddReceivingMiddleware(st.server(env))
	}
	return srv
}

// connect joins a new client, sending through mws, to srv in memory.
func connect(ctx context.Context, srv *mcp.Server, mws ...mcp.Middleware) (*mcp.ClientSession, func(), error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "agent"}, nil)
	client.AddSendingMiddleware(mws...)
	ct, st := mcp.NewInMemoryTransports()
	ss, err := srv.Connect(ctx, st, nil)
	if err != nil {
		return nil, nil, err
	}
	cs, err := client.Connect(ctx, ct, nil)
	if err != nil {
		ss.Close()
		return nil, nil, err
	}
	closeBoth := func() {
		cs.Close()
		ss.Close()
	}
	if _, err := cs.ListTools(ctx, nil); err != nil {
		closeBoth()
		return nil, nil, err
	}
	return cs, closeBoth, nil
}

// charge makes one logical call. A zero timeout leaves it to the strategy.
func charge(ctx context.Context, cs *mcp.ClientSession, c call, timeout time.Duration) callOutcome {
	tenants := [...]string{"tenant-a", "tenant-b"}
	meta := mcp.Meta{metaIntent: c.intent, metaTenant: tenants[c.session]}
	if c.key != "" {
		meta[metaKey] = c.key
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: c.args, Meta: meta})
	return classify(c.intent, res, err)
}

// runJobs runs the jobs on a pool of workers and collects every outcome.
func runJobs(js []job, workers int, do func(call) callOutcome) []callOutcome {
	var mu sync.Mutex
	var outs []callOutcome
	ch := make(chan job)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for j := range ch {
				local := make([]callOutcome, len(j.calls))
				if j.conc {
					var jw sync.WaitGroup
					for i, c := range j.calls {
						jw.Go(func() { local[i] = do(c) })
					}
					jw.Wait()
				} else {
					for i, c := range j.calls {
						local[i] = do(c)
					}
				}
				mu.Lock()
				outs = append(outs, local...)
				mu.Unlock()
			}
		})
	}
	for _, j := range js {
		ch <- j
	}
	close(ch)
	wg.Wait()
	return outs
}

// score compares what each caller was told with what the ledger holds.
func score(outs []callOutcome, l *ledger) metrics {
	var m metrics
	intents := map[string]bool{}
	for _, o := range outs {
		m.calls++
		effects := l.get(o.intent)
		switch o.class {
		case "ok":
			m.ok++
			if !o.own {
				m.wrong++
			}
			if effects == 0 {
				m.missing++
			}
		case "unknown":
			m.unknown++
		case "failed":
			m.failed++
			if effects > 0 {
				m.falseFail++
			}
		}
		// An intent can be called twice; count its duplicates once.
		if !intents[o.intent] {
			intents[o.intent] = true
			if effects > 1 {
				m.dup += effects - 1
			}
		}
	}
	return m
}

// serverEnv is what server-side models see of the scenario.
type serverEnv struct {
	sc      scenario
	mu      sync.Mutex
	rng     *rand.Rand
	onCrash func(req *mcp.CallToolRequest)
	onClose func() // removes what the server left on disk
}

func (e *serverEnv) latency() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sc.slowP > 0 && e.rng.Float64() < e.sc.slowP {
		return e.sc.slow
	}
	return e.sc.fast
}

func crashed(req *mcp.CallToolRequest) bool {
	c, _ := req.Params.Meta[metaCrash].(bool)
	return c
}

func tenantOf(req *mcp.CallToolRequest) string {
	t, _ := req.Params.Meta[metaTenant].(string)
	return t
}

func keyOf(req *mcp.CallToolRequest) (string, bool) {
	k, ok := req.Params.Meta[metaKey].(string)
	return k, ok && k != ""
}
