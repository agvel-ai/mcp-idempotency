package idempotency

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency/faults"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ledger is a fake payments backend that counts the charges per order.
type ledger struct {
	mu      sync.Mutex
	charges map[string]int
	total   atomic.Int64
}

func (l *ledger) charge(order string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.charges[order]++
	l.total.Add(1)
	return l.charges[order]
}

func (l *ledger) count(order string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.charges[order]
}

// duplicates returns how many charges beyond the first each order got, summed.
func (l *ledger) duplicates() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	d := 0
	for _, n := range l.charges {
		if n > 1 {
			d += n - 1
		}
	}
	return d
}

func (l *ledger) orders() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.charges)
}

func newLedger() *ledger { return &ledger{charges: map[string]int{}} }

type chargeIn struct {
	OrderID     string `json:"order_id"`
	AmountMinor int64  `json:"amount_minor"`
	Note        string `json:"note,omitempty"`
}

type chargeOut struct {
	ChargeID string `json:"charge_id"`
	Count    int    `json:"count"`
}

type balanceIn struct {
	Account string `json:"account"`
}

type balanceOut struct {
	Minor int64 `json:"minor"`
}

type limitIn struct {
	Account string `json:"account"`
	Minor   int64  `json:"minor"`
}

type harness struct {
	ledger      *ledger
	reads       atomic.Int64
	limits      atomic.Int64
	slow        time.Duration // charge handler sleeps this long
	retryableN  atomic.Int64  // "flaky" fails this many times first
	mrtrCalls   atomic.Int64
	keysSeen    sync.Map // key -> CallInfo seen by charge
	dedupeEvent func(DedupeEvent)
}

func (h *harness) server(s setup) *mcp.Server {
	caps := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	srv := mcp.NewServer(&mcp.Implementation{Name: "payments", Version: "test"}, &mcp.ServerOptions{Capabilities: caps})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "charge",
		Description: "Charge an order.",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: new(true)},
	}, func(ctx context.Context, req *mcp.CallToolRequest, in chargeIn) (*mcp.CallToolResult, chargeOut, error) {
		if info, ok := InfoFromContext(ctx); ok {
			h.keysSeen.Store(info.Key, info)
		}
		if h.slow > 0 {
			select {
			case <-time.After(h.slow):
			case <-ctx.Done():
				return nil, chargeOut{}, ctx.Err()
			}
		}
		n := h.ledger.charge(in.OrderID)
		return nil, chargeOut{ChargeID: fmt.Sprintf("ch_%s_%d", in.OrderID, n), Count: n}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "get_balance",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
	}, func(ctx context.Context, req *mcp.CallToolRequest, in balanceIn) (*mcp.CallToolResult, balanceOut, error) {
		h.reads.Add(1)
		return nil, balanceOut{Minor: 1000}, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "set_limit",
		Annotations: &mcp.ToolAnnotations{IdempotentHint: true, DestructiveHint: new(false)},
	}, func(ctx context.Context, req *mcp.CallToolRequest, in limitIn) (*mcp.CallToolResult, any, error) {
		h.limits.Add(1)
		return nil, nil, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "flaky",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: new(true)},
	}, func(ctx context.Context, req *mcp.CallToolRequest, in balanceIn) (*mcp.CallToolResult, any, error) {
		if h.retryableN.Add(-1) >= 0 {
			return &mcp.CallToolResult{
				IsError: true,
				Meta:    mcp.Meta{"retryable": true},
				Content: []mcp.Content{&mcp.TextContent{Text: "upstream busy"}},
			}, nil, nil
		}
		return nil, nil, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "two_step",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: new(true)},
	}, func(ctx context.Context, req *mcp.CallToolRequest, in balanceIn) (*mcp.CallToolResult, any, error) {
		if req.Params.RequestState == "" {
			return &mcp.CallToolResult{RequestState: "step-2"}, nil, nil
		}
		h.mrtrCalls.Add(1)
		return nil, map[string]string{"state": req.Params.RequestState}, nil
	})

	if s.dedupe {
		opts := s.dopts
		if opts.Scope == nil {
			opts.Scope = SingleTenant
		}
		if s.covers != nil {
			opts.Covers = func(tool string) bool { return slices.Contains(s.covers, tool) }
		}
		if h.dedupeEvent != nil {
			opts.OnEvent = h.dedupeEvent
		}
		srv.AddReceivingMiddleware(Dedupe(s.store, opts))
	}
	return srv
}

// connect returns a client of a server set up as s says, with its tools listed
// unless s.noList.
func (h *harness) connect(t testing.TB, s setup) *mcp.ClientSession {
	t.Helper()
	if s.store == nil {
		s.store = NewMemoryStore()
	}
	var mws []mcp.Middleware
	if s.retry != nil {
		mws = append(mws, Retry(*s.retry))
	}
	if s.faults != nil {
		mws = append(mws, s.faults.Middleware())
	}
	mws = append(mws, s.clientMW...)
	cs := wire(t, h.server(s), mws...)
	if !s.noList {
		if _, err := cs.ListTools(t.Context(), nil); err != nil {
			t.Fatal(err)
		}
	}
	return cs
}

type setup struct {
	dedupe   bool             // install Dedupe on the server
	covers   []string         // tools Dedupe covers; nil: all
	clientMW []mcp.Middleware // innermost client middleware, after faults
	store    Store
	dopts    DedupeOptions
	retry    *RetryOptions // nil: no Retry middleware
	faults   *faults.Injector
	noList   bool // skip tools/list after connect
}

func newHarness() *harness { return &harness{ledger: newLedger()} }

// wire connects a client, which sends through mws, to srv in memory.
func wire(t testing.TB, srv *mcp.Server, mws ...mcp.Middleware) *mcp.ClientSession {
	t.Helper()
	ct, st := mcp.NewInMemoryTransports()
	ctx := t.Context()
	ss, err := srv.Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "agent", Version: "test"}, nil)
	client.AddSendingMiddleware(mws...)
	cs, err := client.Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cs.Close(); ss.Close() })
	return cs
}

// rtPair is wire, followed by a tools/list.
func rtPair(t testing.TB, srv *mcp.Server, mws ...mcp.Middleware) *mcp.ClientSession {
	t.Helper()
	cs := wire(t, srv, mws...)
	cs.ListTools(t.Context(), nil)
	return cs
}

// fast returns retry options that do not sleep.
func fast(o RetryOptions) *RetryOptions {
	o.sleep = func(ctx context.Context, d time.Duration) error { return ctx.Err() }
	if o.Seed == 0 {
		o.Seed = 1
	}
	return &o
}

// rawCall is a tools/call as server middleware receives it. Empty args means
// none.
func rawCall(tool, key, args string) *mcp.CallToolRequest {
	p := &mcp.CallToolParamsRaw{Name: tool, Meta: mcp.Meta{MetaKey: key}}
	if args != "" {
		p.Arguments = json.RawMessage(args)
	}
	return &mcp.CallToolRequest{Params: p}
}

func chargeArgs(order string) map[string]any {
	return map[string]any{"order_id": order, "amount_minor": 1250}
}

func callCharge(order string) *mcp.CallToolParams {
	return &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs(order)}
}

func keyed(ctx context.Context, cs *mcp.ClientSession, key string, args map[string]any) (*mcp.CallToolResult, error) {
	return cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: args, Meta: mcp.Meta{MetaKey: key}})
}

func textResult(s string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}
}

// direct calls Dedupe without a session in between.
type direct struct {
	t     *testing.T
	store Store
	opts  DedupeOptions
	tool  func(ctx context.Context) (mcp.Result, error)
	runs  atomic.Int64
}

func (d *direct) call(key string, args ...string) (*mcp.CallToolResult, error) {
	d.t.Helper()
	if d.opts.Scope == nil {
		d.opts.Scope = SingleTenant
	}
	if d.opts.InFlightWait == 0 {
		d.opts.InFlightWait = 10 * time.Millisecond
	}
	h := Dedupe(d.store, d.opts)(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		d.runs.Add(1)
		return d.tool(ctx)
	})
	p := &mcp.CallToolParamsRaw{Name: "charge", Arguments: json.RawMessage(`{}`)}
	if len(args) > 0 {
		p.Arguments = json.RawMessage(args[0])
	}
	if key != "" {
		p.Meta = mcp.Meta{MetaKey: key}
	}
	res, err := h(d.t.Context(), "tools/call", &mcp.CallToolRequest{Params: p})
	ctr, _ := res.(*mcp.CallToolResult)
	return ctr, err
}

func wantCode(t *testing.T, err error, code int64) {
	t.Helper()
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != code {
		t.Fatalf("got %v, want code %d", err, code)
	}
}

func wantStatus(t *testing.T, res *mcp.CallToolResult, err error, status string) {
	t.Helper()
	if err != nil || res == nil || res.Meta[MetaStatus] != status {
		t.Fatalf("got %+v, %v, want status %s", res, err, status)
	}
}

func first[T, U any](v T, _ U) T { return v }

func only(e Effect) map[string]Effect { return map[string]Effect{"charge": e} }

func (s *MemoryStore) setClock(now func() time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clock = now
}

// fakeTxStore adds transactions to a MemoryStore, for tests of what the
// middleware does with them. Tools write with write instead of through SQL.
type fakeTxStore struct {
	*MemoryStore
	mu     sync.Mutex
	open   map[string]*fakeTx
	writes map[string]int // committed, by who wrote

	// commitFails, if set, decides what a commit answers. applied says
	// whether it takes effect all the same.
	commitFails func() (applied bool, err error)
}

func (s *fakeTxStore) Begin(ctx context.Context, key, fp string, _, keep time.Duration) (Record, Tx, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.open[key] != nil {
		return Record{State: InFlight, Fingerprint: fp}, nil, nil
	}
	rec, err := s.MemoryStore.Lookup(ctx, key)
	switch {
	case err != nil:
		return Record{}, nil, err
	case rec.State == Free:
		rec = Record{State: Acquired, Fingerprint: fp, Fence: 1, Now: s.now()}
	case rec.State == Lapsed && rec.Fingerprint == fp:
		rec = Record{State: Acquired, Fingerprint: fp, Fence: rec.Fence + 1, TakenOver: true, Vanished: rec.Fence, Now: s.now()}
	default:
		return rec, nil, nil
	}
	tx := &fakeTx{s: s, key: key, fp: fp, rec: rec, keep: keep, pending: map[string]int{}}
	s.open[key] = tx
	return rec, tx, nil
}

func (s *fakeTxStore) Lookup(ctx context.Context, key string) (Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.open[key] != nil {
		return Record{State: InFlight}, nil
	}
	return s.MemoryStore.Lookup(ctx, key)
}

// write is what a tool does in the transaction that holds key.
func (s *fakeTxStore) write(key, who string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if tx := s.open[key]; tx != nil {
		tx.pending[who]++
	}
}

func (s *fakeTxStore) committed() (n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.writes {
		n += w
	}
	return n
}

// commitItself is a tool that commits its transaction, against the rules.
func (s *fakeTxStore) commitItself(ctx context.Context, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx := s.open[key]
	s.MemoryStore.Acquire(ctx, key, tx.fp, 0, tx.keep)
	tx.apply()
	tx.end()
}

type fakeTx struct {
	s       *fakeTxStore
	key, fp string
	rec     Record
	keep    time.Duration
	pending map[string]int
	over    bool
}

func (tx *fakeTx) SQL() *sql.Tx { return new(sql.Tx) }

func (tx *fakeTx) Undo(context.Context) error {
	tx.s.mu.Lock()
	defer tx.s.mu.Unlock()
	clear(tx.pending)
	return nil
}

func (tx *fakeTx) Commit(ctx context.Context, result []byte) error {
	tx.s.mu.Lock()
	defer tx.s.mu.Unlock()
	if tx.over {
		return ErrRolledBack
	}
	applied, answer := true, error(nil)
	if tx.s.commitFails != nil {
		applied, answer = tx.s.commitFails()
	}
	tx.end()
	if !applied {
		return cmp.Or(answer, ErrRolledBack)
	}
	tx.apply()
	r, err := tx.s.MemoryStore.Acquire(ctx, tx.key, tx.fp, time.Hour, tx.keep)
	if err == nil && r.State == Acquired {
		err = tx.s.MemoryStore.Complete(ctx, tx.key, r.Token, bytes.Clone(result), tx.keep)
	}
	return errors.Join(err, answer)
}

func (tx *fakeTx) apply() {
	for who, n := range tx.pending {
		tx.s.writes[who] += n
	}
}

func (tx *fakeTx) end() {
	tx.over = true
	if tx.s.open[tx.key] == tx {
		delete(tx.s.open, tx.key)
	}
}

func (tx *fakeTx) Rollback() error {
	tx.s.mu.Lock()
	defer tx.s.mu.Unlock()
	if tx.over {
		return sql.ErrTxDone
	}
	tx.end()
	return nil
}

func newFakeTxStore() *fakeTxStore {
	return &fakeTxStore{MemoryStore: NewMemoryStore(), open: map[string]*fakeTx{}, writes: map[string]int{}}
}
