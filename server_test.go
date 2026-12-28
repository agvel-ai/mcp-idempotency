package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func keyed(ctx context.Context, cs *mcp.ClientSession, key string, args map[string]any) (*mcp.CallToolResult, error) {
	return cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: args, Meta: mcp.Meta{MetaKey: key}})
}

func structured(t *testing.T, r *mcp.CallToolResult) chargeOut {
	t.Helper()
	b, _ := json.Marshal(r.StructuredContent)
	var out chargeOut
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestConcurrentDuplicatesRunOnce(t *testing.T) {
	h := newHarness()
	h.slow = 50 * time.Millisecond
	var mu sync.Mutex
	events := map[string]int{}
	h.dedupeEvent = func(e DedupeEvent) { mu.Lock(); events[e.Outcome]++; mu.Unlock() }
	cs := h.connect(t, setup{dedupe: true})
	const n = 20
	ids := make([]string, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			res, err := keyed(t.Context(), cs, "k1", chargeArgs("o1"))
			if err != nil {
				t.Error(err)
				return
			}
			ids[i] = structured(t, res).ChargeID
		})
	}
	wg.Wait()
	if got := h.ledger.count("o1"); got != 1 {
		t.Fatalf("charged %d times, want 1", got)
	}
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("results differ: %v", ids)
		}
	}
	if events["executed"] != 1 || events["replayed"] != n-1 {
		t.Fatalf("events = %v", events)
	}
}

func TestKeyConflict(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true})
	ctx := t.Context()
	if _, err := keyed(ctx, cs, "k1", chargeArgs("o1")); err != nil {
		t.Fatal(err)
	}
	_, err := keyed(ctx, cs, "k1", chargeArgs("o2"))
	var we *jsonrpc.Error
	if !errors.As(err, &we) || we.Code != CodeKeyConflict {
		t.Fatalf("err = %v, want key conflict", err)
	}
	// Free text that does not change intent still counts: the server cannot
	// know which fields matter, so the client must keep arguments stable.
	args := chargeArgs("o1")
	args["note"] = "again"
	if _, err := keyed(ctx, cs, "k1", args); !errors.As(err, &we) || we.Code != CodeKeyConflict {
		t.Fatalf("note change: err = %v", err)
	}
	if h.ledger.count("o2") != 0 {
		t.Fatal("conflicting call ran")
	}
}

func TestEquivalentArgumentsReplay(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true})
	ctx := t.Context()
	if _, err := keyed(ctx, cs, "k1", map[string]any{"order_id": "o1", "amount_minor": 1250}); err != nil {
		t.Fatal(err)
	}
	res, err := keyed(ctx, cs, "k1", map[string]any{"amount_minor": 1.25e3, "order_id": "o1"})
	if err != nil || res.Meta[MetaStatus] != StatusReplayed {
		t.Fatalf("status %v err %v", res.Meta[MetaStatus], err)
	}
}

func TestInProgressError(t *testing.T) {
	h := newHarness()
	h.slow = 300 * time.Millisecond
	cs := h.connect(t, setup{dedupe: true, dopts: DedupeOptions{InFlightWait: 20 * time.Millisecond}})
	ctx := t.Context()
	done := make(chan error, 1)
	go func() { _, err := keyed(ctx, cs, "k1", chargeArgs("o1")); done <- err }()
	time.Sleep(50 * time.Millisecond)
	_, err := keyed(ctx, cs, "k1", chargeArgs("o1"))
	var we *jsonrpc.Error
	if !errors.As(err, &we) || we.Code != CodeInProgress || retryAfter(we) != 20*time.Millisecond {
		t.Fatalf("err = %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if h.ledger.count("o1") != 1 {
		t.Fatal("ran twice")
	}
}

func TestRetryWaitsOutInProgress(t *testing.T) {
	h := newHarness()
	h.slow = 150 * time.Millisecond
	opts := RetryOptions{MaxAttempts: 20, BaseDelay: 10 * time.Millisecond, MaxDelay: 20 * time.Millisecond, Seed: 1}
	cs := h.connect(t, setup{dedupe: true, dopts: DedupeOptions{InFlightWait: 10 * time.Millisecond}, retry: &opts})
	ctx := t.Context()
	done := make(chan error, 1)
	go func() { _, err := keyed(ctx, cs, "k1", chargeArgs("o1")); done <- err }()
	time.Sleep(30 * time.Millisecond)
	res, err := keyed(ctx, cs, "k1", chargeArgs("o1"))
	if err != nil {
		t.Fatal(err)
	}
	if res.Meta[MetaStatus] != StatusReplayed {
		t.Fatalf("status = %v", res.Meta[MetaStatus])
	}
	<-done
	if h.ledger.count("o1") != 1 {
		t.Fatal("ran twice")
	}
}

func TestErrorResultsAreNotStored(t *testing.T) {
	h := newHarness()
	h.retryableN.Store(1)
	cs := h.connect(t, setup{dedupe: true})
	ctx := t.Context()
	call := func() *mcp.CallToolResult {
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "flaky", Arguments: map[string]any{"account": "a"}, Meta: mcp.Meta{MetaKey: "k"}})
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	if r := call(); !r.IsError || r.Meta[MetaStatus] != StatusReleased {
		t.Fatalf("first: %+v", r)
	}
	if r := call(); r.IsError || r.Meta[MetaStatus] != StatusExecuted {
		t.Fatalf("second should run again and succeed: %+v", r)
	}
	if r := call(); r.Meta[MetaStatus] != StatusReplayed {
		t.Fatalf("third should replay: %+v", r)
	}
}

func TestTTLExpiry(t *testing.T) {
	h := newHarness()
	store := NewMemoryStore()
	now := time.Unix(1_800_000_000, 0)
	var mu sync.Mutex
	store.setClock(func() time.Time { mu.Lock(); defer mu.Unlock(); return now })
	cs := h.connect(t, setup{dedupe: true, store: store, dopts: DedupeOptions{TTL: time.Hour}})
	ctx := t.Context()
	keyed(ctx, cs, "k1", chargeArgs("o1"))
	mu.Lock()
	now = now.Add(59 * time.Minute)
	mu.Unlock()
	if r, _ := keyed(ctx, cs, "k1", chargeArgs("o1")); r.Meta[MetaStatus] != StatusReplayed {
		t.Fatal("want replay inside TTL")
	}
	mu.Lock()
	now = now.Add(2 * time.Minute)
	mu.Unlock()
	if r, _ := keyed(ctx, cs, "k1", chargeArgs("o1")); r.Meta[MetaStatus] != StatusExecuted {
		t.Fatal("want a fresh run after TTL")
	}
	if h.ledger.count("o1") != 2 {
		t.Fatalf("charged %d", h.ledger.count("o1"))
	}
}

// A holder that died mid-call: it acquired the key and never finished. By
// default the retry learns that the outcome is unknown and nothing runs
// again.
func TestTakeOverAfterLeaseLapses(t *testing.T) {
	for _, policy := range []Effect{OneShot, Repeatable} {
		h := newHarness()
		store := NewMemoryStore()
		now := time.Unix(1_800_000_000, 0)
		var mu sync.Mutex
		store.setClock(func() time.Time { mu.Lock(); defer mu.Unlock(); return now })
		cs := h.connect(t, setup{dedupe: true, store: store, dopts: DedupeOptions{Lease: 10 * time.Second,
			InFlightWait: 10 * time.Millisecond, Effects: map[string]Effect{"charge": policy}}})
		ctx := t.Context()
		fp, _ := Fingerprint("charge", chargeArgs("o1"))
		dead, _ := store.Acquire(ctx, "13:single-tenant|k1", fp, 10*time.Second, time.Hour)
		if dead.State != Acquired {
			t.Fatal("setup")
		}
		if _, err := keyed(ctx, cs, "k1", chargeArgs("o1")); err == nil {
			t.Fatal("want in-progress while the lease lives")
		}
		mu.Lock()
		now = now.Add(11 * time.Second)
		mu.Unlock()
		res, err := keyed(ctx, cs, "k1", chargeArgs("o1"))
		switch policy {
		case OneShot:
			var we *jsonrpc.Error
			if !errors.As(err, &we) || we.Code != CodeOutcomeUnknown || h.ledger.count("o1") != 0 {
				t.Fatalf("unknown policy: err %v, charged %d", err, h.ledger.count("o1"))
			}
			// The verdict sticks for later retries.
			if _, err := keyed(ctx, cs, "k1", chargeArgs("o1")); !errors.As(err, &we) || we.Code != CodeOutcomeUnknown {
				t.Fatalf("second retry: %v", err)
			}
		case Repeatable:
			if err != nil || res.Meta[MetaStatus] != StatusExecuted {
				t.Fatalf("rerun policy: res %v err %v", res, err)
			}
			v, _ := h.keysSeen.Load("k1")
			if info := v.(CallInfo); !info.TakenOver || info.Fence <= dead.Fence {
				t.Fatalf("handler info = %+v, dead fence %d", info, dead.Fence)
			}
		}
		// The dead holder can no longer write.
		if err := store.Complete(ctx, "13:single-tenant|k1", dead.Token, []byte("{}"), time.Hour); !errors.Is(err, ErrNotHolder) {
			t.Fatalf("stale holder completed: %v", err)
		}
	}
}

func TestLeaseRenewedWhileHandlerRuns(t *testing.T) {
	h := newHarness()
	h.slow = 200 * time.Millisecond
	var mu sync.Mutex
	events := map[string]int{}
	h.dedupeEvent = func(e DedupeEvent) { mu.Lock(); events[e.Outcome]++; mu.Unlock() }
	cs := h.connect(t, setup{dedupe: true, dopts: DedupeOptions{Lease: 30 * time.Millisecond, InFlightWait: time.Second}})
	ctx := t.Context()
	done := make(chan struct{})
	go func() { keyed(ctx, cs, "k1", chargeArgs("o1")); close(done) }()
	time.Sleep(100 * time.Millisecond) // well past one lease
	res, err := keyed(ctx, cs, "k1", chargeArgs("o1"))
	<-done
	if err != nil || res.Meta[MetaStatus] != StatusReplayed {
		t.Fatalf("status %v err %v", res.Meta[MetaStatus], err)
	}
	if h.ledger.count("o1") != 1 || events["taken-over"] != 0 {
		t.Fatalf("charged %d, events %v", h.ledger.count("o1"), events)
	}
}

func TestScopeSeparatesTenants(t *testing.T) {
	h := newHarness()
	scope := func(ctx context.Context, req *mcp.CallToolRequest) string {
		s, _ := req.Params.Meta["tenant"].(string)
		return s
	}
	cs := h.connect(t, setup{dedupe: true, dopts: DedupeOptions{Scope: scope}})
	ctx := t.Context()
	for _, tenant := range []string{"acme", "globex"} {
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o-" + tenant),
			Meta: mcp.Meta{MetaKey: "same-key", "tenant": tenant}})
		if err != nil || res.Meta[MetaStatus] != StatusExecuted {
			t.Fatalf("%s: status %v err %v", tenant, res.Meta[MetaStatus], err)
		}
	}
}

func TestKeyTooLong(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true})
	long := make([]byte, MaxKeyLen+1)
	for i := range long {
		long[i] = 'k'
	}
	_, err := keyed(t.Context(), cs, string(long), chargeArgs("o1"))
	var we *jsonrpc.Error
	if !errors.As(err, &we) || we.Code != jsonrpc.CodeInvalidParams {
		t.Fatalf("err = %v", err)
	}
}

func TestUnkeyedCallsPassThrough(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true})
	for range 2 {
		res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
		if err != nil || res.Meta[MetaStatus] != nil {
			t.Fatalf("res %v err %v", res, err)
		}
	}
	if h.ledger.count("o1") != 2 {
		t.Fatal("unkeyed calls must not be deduplicated")
	}
}

func TestInputRequiredIsNotStored(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true, retry: fast(RetryOptions{})})
	ctx := WithKey(t.Context(), "two-step-1")
	for i, want := range []string{StatusExecuted, StatusReplayed} {
		res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "two_step", Arguments: map[string]any{"account": "a"}})
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if res.Meta[MetaStatus] != want {
			t.Fatalf("call %d: status %v, want %s", i, res.Meta[MetaStatus], want)
		}
	}
	if got := h.mrtrCalls.Load(); got != 1 {
		t.Fatalf("second step ran %d times, want 1", got)
	}
}

// The SDK does not recover handler panics, so test the middleware directly.
func TestPanicMarksOutcomeUnknown(t *testing.T) {
	store := NewMemoryStore()
	mw := Dedupe(store, DedupeOptions{Scope: SingleTenant})
	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "x", Arguments: json.RawMessage(`{}`), Meta: mcp.Meta{MetaKey: "k"}}}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("want panic")
			}
		}()
		mw(func(context.Context, string, mcp.Request) (mcp.Result, error) { panic("boom") })(t.Context(), "tools/call", req)
	}()
	ran := false
	_, err := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		ran = true
		return &mcp.CallToolResult{}, nil
	})(t.Context(), "tools/call", req)
	var we *jsonrpc.Error
	if ran || !errors.As(err, &we) || we.Code != CodeOutcomeUnknown {
		t.Fatalf("ran %v err %v", ran, err)
	}
}

// A plain (non JSON-RPC) error says nothing about whether the tool acted.
func TestHandlerErrorMarksOutcomeUnknown(t *testing.T) {
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})
	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "x", Arguments: json.RawMessage(`{}`), Meta: mcp.Meta{MetaKey: "k"}}}
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) { return nil, errors.New("db timeout") })
	h(t.Context(), "tools/call", req)
	_, err := h(t.Context(), "tools/call", req)
	var we *jsonrpc.Error
	if !errors.As(err, &we) || we.Code != CodeOutcomeUnknown {
		t.Fatalf("err %v", err)
	}
}

// A JSON-RPC error may come from a server the tool called after it acted, so
// only the bare errors that refuse a call let a retry run it.
func TestJSONRPCErrorFromHandler(t *testing.T) {
	rpc := func(code int64) error { return &jsonrpc.Error{Code: code, Message: "downstream"} }
	for _, tc := range []struct {
		name string
		err  error
		runs int
	}{
		{"unknown tool", rpc(jsonrpc.CodeInvalidParams), 2},
		{"method not found", rpc(jsonrpc.CodeMethodNotFound), 2},
		{"wrapped invalid params", fmt.Errorf("notify: %w", rpc(jsonrpc.CodeInvalidParams)), 1},
		{"internal", rpc(jsonrpc.CodeInternalError), 1},
		{"not started, from downstream", rpc(CodeNotStarted), 1},
		{"outcome unknown, from downstream", rpc(CodeOutcomeUnknown), 1},
		{"transport, from downstream", fmt.Errorf("calling: %w", rpc(codeRejected)), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runs := 0
			h := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})(
				func(context.Context, string, mcp.Request) (mcp.Result, error) { runs++; return nil, tc.err })
			req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "x", Meta: mcp.Meta{MetaKey: "k"}}}
			for range 2 {
				_, err := h(t.Context(), "tools/call", req)
				we, ok := errors.AsType[*jsonrpc.Error](err)
				if !ok || (tc.runs == 1) != (we.Code == CodeOutcomeUnknown) {
					t.Errorf("err = %v", err)
				}
			}
			if runs != tc.runs {
				t.Errorf("ran %d times, want %d", runs, tc.runs)
			}
		})
	}
}

// releaseFails fails the first n Releases.
type releaseFails struct {
	*MemoryStore
	n int
}

func (s *releaseFails) Release(ctx context.Context, key, token string) error {
	if s.n--; s.n >= 0 {
		return errors.New("db down")
	}
	return s.MemoryStore.Release(ctx, key, token)
}

// The SDK hides a typed handler's wrapped error in an error result; a bare one
// reaches Dedupe.
func TestErrorFromTypedHandler(t *testing.T) {
	bare := &jsonrpc.Error{Code: CodeOutcomeUnknown, Message: "downstream"}
	for _, tc := range []struct {
		err     error
		unknown bool
	}{{bare, true}, {fmt.Errorf("after charge: %w", bare), false}} {
		runs := 0
		srv := mcp.NewServer(&mcp.Implementation{Name: "s"}, nil)
		mcp.AddTool(srv, &mcp.Tool{Name: "x"}, func(context.Context, *mcp.CallToolRequest, struct{}) (*mcp.CallToolResult, any, error) {
			runs++
			return nil, nil, tc.err
		})
		srv.AddReceivingMiddleware(Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant}))
		ct, st := mcp.NewInMemoryTransports()
		ss, err := srv.Connect(t.Context(), st, nil)
		if err != nil {
			t.Fatal(err)
		}
		cs, err := mcp.NewClient(&mcp.Implementation{Name: "c"}, nil).Connect(t.Context(), ct, nil)
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "x", Meta: mcp.Meta{MetaKey: "k"}})
			we, ok := errors.AsType[*jsonrpc.Error](err)
			if unknown := ok && we.Code == CodeOutcomeUnknown; unknown != tc.unknown || (!unknown && !res.IsError) {
				t.Errorf("%v: got %+v, %v", tc.err, res, err)
			}
		}
		if runs != 1 {
			t.Errorf("%v: ran %d times", tc.err, runs)
		}
		cs.Close()
		ss.Close()
	}
}

func TestReleaseFailureAfterInputRequest(t *testing.T) {
	h := Dedupe(&releaseFails{NewMemoryStore(), 3}, DedupeOptions{Scope: SingleTenant})(
		func(context.Context, string, mcp.Request) (mcp.Result, error) {
			return &mcp.CallToolResult{RequestState: "s"}, nil
		})
	_, err := h(t.Context(), "tools/call", &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "x", Meta: mcp.Meta{MetaKey: "k"}}})
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeOutcomeUnknown {
		t.Errorf("err = %v, want outcome unknown", err)
	}
}

func TestReleaseFailure(t *testing.T) {
	for _, tc := range []struct {
		fails           int
		status, outcome string
	}{{2, StatusReleased, "released"}, {3, StatusUnrecorded, "unrecorded"}} {
		var last DedupeEvent
		h := Dedupe(&releaseFails{NewMemoryStore(), tc.fails}, DedupeOptions{Scope: SingleTenant, OnEvent: func(e DedupeEvent) { last = e }})(
			func(context.Context, string, mcp.Request) (mcp.Result, error) {
				return &mcp.CallToolResult{IsError: true, Meta: mcp.Meta{"retryable": true}}, nil
			})
		res, err := h(t.Context(), "tools/call", &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "x", Meta: mcp.Meta{MetaKey: "k"}}})
		if err != nil {
			t.Fatal(err)
		}
		if st := res.(*mcp.CallToolResult).Meta[MetaStatus]; st != tc.status || last.Outcome != tc.outcome {
			t.Errorf("%d failures: status %v, event %q, want %q and %q", tc.fails, st, last.Outcome, tc.status, tc.outcome)
		}
	}
}

func TestErrorResultsAreReplayed(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true})
	ctx := t.Context()
	p := &mcp.CallToolParams{Name: "charge", Arguments: map[string]any{"order_id": "o1"}, Meta: mcp.Meta{MetaKey: "k"}}
	// amount_minor missing: the SDK returns a validation error result.
	for i, want := range []string{StatusExecuted, StatusReplayed} {
		res, err := cs.CallTool(ctx, p)
		if err != nil || !res.IsError || res.Meta[MetaStatus] != want {
			t.Fatalf("call %d: %+v %v", i, res, err)
		}
	}
}

// A client that gives up on an attempt cancels it on the server. If the
// handler stops on that cancellation, nobody knows whether it acted, and a
// retry must not run it again.
func TestCancelledCallIsNotRunAgain(t *testing.T) {
	h := newHarness()
	h.slow = 300 * time.Millisecond
	opts := RetryOptions{MaxAttempts: 5, AttemptTimeout: 40 * time.Millisecond, BaseDelay: time.Millisecond, Seed: 1}
	cs := h.connect(t, setup{dedupe: true, retry: &opts})
	_, err := cs.CallTool(t.Context(), callCharge("o1"))
	var unknown *OutcomeUnknownError
	if !errors.As(err, &unknown) {
		t.Fatalf("err = %v, want outcome unknown", err)
	}
	t.Logf("reason %q after %d attempts", unknown.Reason, unknown.Attempts)
	time.Sleep(350 * time.Millisecond)
	if n := h.ledger.count("o1"); n > 1 {
		t.Fatalf("charged %d times", n)
	}
}

type failingStore struct{ Store }

func (failingStore) Acquire(context.Context, string, string, time.Duration, time.Duration) (Record, error) {
	return Record{}, errors.New("db down")
}

func TestStoreDownFailsClosed(t *testing.T) {
	ran := false
	mw := Dedupe(failingStore{}, DedupeOptions{Scope: SingleTenant})
	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "x", Arguments: json.RawMessage(`{}`), Meta: mcp.Meta{MetaKey: "k"}}}
	_, err := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		ran = true
		return &mcp.CallToolResult{}, nil
	})(t.Context(), "tools/call", req)
	var we *jsonrpc.Error
	if !errors.As(err, &we) || we.Code != CodeNotStarted || ran {
		t.Fatalf("err %v ran %v", err, ran)
	}
}

type stolenStore struct{ *MemoryStore }

func (stolenStore) Extend(context.Context, string, string, time.Duration) error { return ErrNotHolder }

func (stolenStore) Complete(context.Context, string, string, []byte, time.Duration) error {
	return ErrNotHolder
}

// When another call takes the key, the running handler is told to stop and
// its caller is told to ask again, not "executed".
func TestLeaseLossCancelsHandler(t *testing.T) {
	mw := Dedupe(stolenStore{NewMemoryStore()}, DedupeOptions{Scope: SingleTenant, Effects: map[string]Effect{"x": Repeatable}, Lease: 15 * time.Millisecond})
	var cause error
	h := mw(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		select {
		case <-ctx.Done():
			cause = context.Cause(ctx)
		case <-time.After(time.Second):
		}
		return &mcp.CallToolResult{}, nil
	})
	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "x", Arguments: json.RawMessage(`{}`), Meta: mcp.Meta{MetaKey: "k"}}}
	_, err := h(t.Context(), "tools/call", req)
	var we *jsonrpc.Error
	if !errors.Is(cause, ErrLeaseLost) || !errors.As(err, &we) || we.Code != CodeInProgress {
		t.Fatalf("cause %v, err %v", cause, err)
	}
}

// Initialize and tools/list carry what clients need to trust the server,
// without changing the server's own options.
func TestAdvertisesCoveredTools(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true, covers: []string{"charge"}})
	exp := cs.InitializeResult().Capabilities.Experimental[CapabilityKey].(map[string]any)
	if exp["metaKey"] != MetaKey {
		t.Fatalf("capability %v", exp)
	}
	lt, err := cs.ListTools(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, tool := range lt.Tools {
		_, marked := tool.Meta[CapabilityKey]
		if marked != (tool.Name == "charge") {
			t.Errorf("tool %s marked %v", tool.Name, marked)
		}
	}
}

// A result too large to keep is returned once; a retry learns that it ran.
func TestOversizedResultNotKept(t *testing.T) {
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant, MaxResultBytes: 64})
	runs := 0
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		runs++
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("x", 200)}}}, nil
	})
	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "x", Arguments: json.RawMessage(`{}`), Meta: mcp.Meta{MetaKey: "k"}}}
	if res, err := h(t.Context(), "tools/call", req); err != nil || res.(*mcp.CallToolResult).Meta[MetaStatus] != StatusExecuted {
		t.Fatalf("first: %v %v", res, err)
	}
	_, err := h(t.Context(), "tools/call", req)
	var we *jsonrpc.Error
	if !errors.As(err, &we) || we.Code != CodeResultNotKept || runs != 1 {
		t.Fatalf("retry: %v, runs %d", err, runs)
	}
}
