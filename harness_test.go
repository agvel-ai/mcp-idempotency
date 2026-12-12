package idempotency

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency/faults"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ledger is a fake payments backend: every executed charge is recorded, so a
// test can count how many times each order was charged.
type ledger struct {
	mu      sync.Mutex
	charges map[string]int
	total   atomic.Int64
}

func newLedger() *ledger { return &ledger{charges: map[string]int{}} }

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

func boolp(b bool) *bool { return &b }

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

func (h *harness) server(s setup) *mcp.Server {
	caps := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	srv := mcp.NewServer(&mcp.Implementation{Name: "payments", Version: "test"}, &mcp.ServerOptions{Capabilities: caps})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "charge",
		Description: "Charge an order.",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: boolp(true)},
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
		Annotations: &mcp.ToolAnnotations{IdempotentHint: true, DestructiveHint: boolp(false)},
	}, func(ctx context.Context, req *mcp.CallToolRequest, in limitIn) (*mcp.CallToolResult, any, error) {
		h.limits.Add(1)
		return nil, nil, nil
	})

	mcp.AddTool(srv, &mcp.Tool{
		Name:        "flaky",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: boolp(true)},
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
		Annotations: &mcp.ToolAnnotations{DestructiveHint: boolp(true)},
	}, func(ctx context.Context, req *mcp.CallToolRequest, in balanceIn) (*mcp.CallToolResult, any, error) {
		if req.Params.RequestState == "" {
			// Ask the client to come back with this state.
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

func newHarness() *harness { return &harness{ledger: newLedger()} }

// connect wires a client and server in memory and lists tools.
func (h *harness) connect(t testing.TB, s setup) *mcp.ClientSession {
	t.Helper()
	if s.store == nil {
		s.store = NewMemoryStore()
	}
	srv := h.server(s)
	ct, st := mcp.NewInMemoryTransports()
	ctx := context.Background()
	ss, err := srv.Connect(ctx, st, nil)
	if err != nil {
		t.Fatal(err)
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "agent", Version: "test"}, nil)
	var mws []mcp.Middleware
	if s.retry != nil {
		mws = append(mws, Retry(*s.retry))
	}
	if s.faults != nil {
		mws = append(mws, s.faults.Middleware())
	}
	mws = append(mws, s.clientMW...)
	client.AddSendingMiddleware(mws...)
	cs, err := client.Connect(ctx, ct, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cs.Close(); ss.Close() })
	if !s.noList {
		if _, err := cs.ListTools(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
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

func chargeArgs(order string) map[string]any {
	return map[string]any{"order_id": order, "amount_minor": 1250}
}

func (l *ledger) orders() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.charges)
}

func callCharge(order string) *mcp.CallToolParams {
	return &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs(order)}
}
