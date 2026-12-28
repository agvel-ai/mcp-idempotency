package idempotency

import (
	"context"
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

// connectLossy is connect, with the first n responses lost under Retry.
func (h *harness) connectLossy(t *testing.T, s setup, n int64) *mcp.ClientSession {
	t.Helper()
	s.clientMW = append(s.clientMW, loseResponses(1, n))
	return h.connect(t, s)
}

// loseResponses is client middleware that lets tools/call attempts first to
// last, counted from 1, reach the server and then throws their responses away.
func loseResponses(first, last int64) mcp.Middleware {
	var seen atomic.Int64
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if method == "tools/call" {
				if n := seen.Add(1); n >= first && n <= last {
					return nil, errors.New("connection reset by peer")
				}
			}
			return res, err
		}
	}
}

type recorder struct {
	mu       sync.Mutex
	attempts []Attempt
}

func (r *recorder) on(a Attempt) {
	r.mu.Lock()
	r.attempts = append(r.attempts, a)
	r.mu.Unlock()
}

func (r *recorder) all() []Attempt {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.attempts)
}

func TestKeyOnWritesNotReads(t *testing.T) {
	h := newHarness()
	rec := &recorder{}
	cs := h.connect(t, setup{dedupe: true, retry: fast(RetryOptions{OnAttempt: rec.on})})
	ctx := t.Context()
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	if err != nil {
		t.Fatal(err)
	}
	if res.Meta[MetaStatus] != StatusExecuted {
		t.Fatalf("status = %v, want executed", res.Meta[MetaStatus])
	}
	if _, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "get_balance", Arguments: map[string]any{"account": "a"}}); err != nil {
		t.Fatal(err)
	}
	a := rec.all()
	if len(a) != 2 {
		t.Fatalf("attempts = %d, want 2", len(a))
	}
	if a[0].Key == "" || a[0].Key != res.Meta[MetaKey] {
		t.Errorf("charge key %q, echoed %v", a[0].Key, res.Meta[MetaKey])
	}
	if a[1].Key != "" {
		t.Errorf("read-only call got key %q", a[1].Key)
	}
}

func TestLostResponseReplayedWhenServerDedupes(t *testing.T) {
	h := newHarness()
	rec := &recorder{}
	cs := h.connectLossy(t, setup{dedupe: true, retry: fast(RetryOptions{OnAttempt: rec.on})}, 1)
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	if err != nil {
		t.Fatal(err)
	}
	if got := h.ledger.count("o1"); got != 1 {
		t.Fatalf("charged %d times, want 1", got)
	}
	if res.Meta[MetaStatus] != StatusReplayed {
		t.Fatalf("status = %v, want replayed", res.Meta[MetaStatus])
	}
	a := rec.all()
	if len(a) != 2 || a[0].Outcome != "unknown" || !a[0].Safe || !a[0].Retry {
		t.Fatalf("attempts = %+v", a)
	}
}

func TestLostResponseNotRetriedWithoutDedupe(t *testing.T) {
	h := newHarness()
	cs := h.connectLossy(t, setup{retry: fast(RetryOptions{})}, 1)
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	ou, ok := errors.AsType[*OutcomeUnknownError](err)
	if !ok || !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("err = %v, want OutcomeUnknownError", err)
	}
	if ou.Attempts != 1 || ou.Key == "" || ou.Reason != "not retryable" || ou.Tool != "charge" {
		t.Fatalf("error = %+v", ou)
	}
	if got := h.ledger.count("o1"); got != 1 {
		t.Fatalf("charged %d times, want 1", got)
	}
}

// A client told not to count on the server does not retry on its own; the
// caller reconciles with the key from the error.
func TestReconcileWithKeyFromError(t *testing.T) {
	h := newHarness()
	cs := h.connectLossy(t, setup{dedupe: true, retry: fast(RetryOptions{Dedupe: DedupeNever})}, 1)
	ctx := t.Context()
	_, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	ou, ok := errors.AsType[*OutcomeUnknownError](err)
	if !ok {
		t.Fatalf("err = %v", err)
	}
	res, err := cs.CallTool(WithKey(ctx, ou.Key), &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	if err != nil {
		t.Fatal(err)
	}
	if res.Meta[MetaStatus] != StatusReplayed || h.ledger.count("o1") != 1 {
		t.Fatalf("status %v, charged %d", res.Meta[MetaStatus], h.ledger.count("o1"))
	}
}

// A result that claims to be deduplicated grants no trust. Only the
// tools/list mark from Dedupe counts.
func TestForgedEchoGrantsNoTrust(t *testing.T) {
	h := newHarness()
	forge := func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if r, ok := res.(*mcp.CallToolResult); ok {
				r.Meta = mcp.Meta{MetaStatus: StatusExecuted, MetaKey: "x"}
			}
			return res, err
		}
	}
	srv := h.server(setup{})
	srv.AddReceivingMiddleware(forge)
	cs := rtPair(t, srv, Retry(*fast(RetryOptions{})), loseResponses(2, 2))
	ctx := t.Context()
	if _, err := cs.CallTool(ctx, callCharge("o1")); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.CallTool(ctx, callCharge("o2")); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("second call: %v, want outcome unknown", err)
	}
	if got := h.ledger.count("o2"); got != 1 {
		t.Fatalf("charged o2 %d times", got)
	}
}

func TestReadOnlyRetriedWithoutDedupe(t *testing.T) {
	h := newHarness()
	cs := h.connectLossy(t, setup{retry: fast(RetryOptions{})}, 1)
	if _, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "get_balance", Arguments: map[string]any{"account": "a"}}); err != nil {
		t.Fatal(err)
	}
	if got := h.reads.Load(); got != 2 {
		t.Fatalf("reads = %d, want 2", got)
	}
}

func TestIdempotentHintRetriedWithoutDedupe(t *testing.T) {
	h := newHarness()
	cs := h.connectLossy(t, setup{retry: fast(RetryOptions{})}, 1)
	if _, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "set_limit", Arguments: map[string]any{"account": "a", "minor": 5}}); err != nil {
		t.Fatal(err)
	}
	if got := h.limits.Load(); got != 2 {
		t.Fatalf("set_limit ran %d times, want 2", got)
	}
}

func TestUnlistedToolIsTreatedAsWrite(t *testing.T) {
	h := newHarness()
	cs := h.connectLossy(t, setup{retry: fast(RetryOptions{}), noList: true}, 1)
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "get_balance", Arguments: map[string]any{"account": "a"}})
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("err = %v, want outcome unknown", err)
	}
}

func TestToolPolicyOverride(t *testing.T) {
	h := newHarness()
	// Declaring a non-idempotent write idempotent makes the client retry it
	// blindly: this is the bug this package exists to prevent.
	cs := h.connectLossy(t, setup{retry: fast(RetryOptions{Tools: map[string]ToolPolicy{"charge": {Idempotent: true}}})}, 1)
	if _, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")}); err != nil {
		t.Fatal(err)
	}
	if got := h.ledger.count("o1"); got != 2 {
		t.Fatalf("charged %d times, want 2 (the duplicate a blind retry causes)", got)
	}

	h2 := newHarness()
	cs2 := h2.connectLossy(t, setup{dedupe: true,
		retry: fast(RetryOptions{Tools: map[string]ToolPolicy{"charge": {NoRetry: true}}})}, 1)
	_, err := cs2.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("NoRetry: err = %v", err)
	}
}

func TestRetryableResult(t *testing.T) {
	h := newHarness()
	h.retryableN.Store(2)
	rec := &recorder{}
	cs := h.connect(t, setup{retry: fast(RetryOptions{OnAttempt: rec.on})})
	res, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "flaky", Arguments: map[string]any{"account": "a"}})
	if err != nil || res.IsError {
		t.Fatalf("res=%+v err=%v", res, err)
	}
	if a := rec.all(); len(a) != 3 || a[0].Outcome != "retryable-result" {
		t.Fatalf("attempts = %+v", a)
	}
}

func TestFinalErrorNotRetried(t *testing.T) {
	h := newHarness()
	rec := &recorder{}
	cs := h.connect(t, setup{dedupe: true, retry: fast(RetryOptions{OnAttempt: rec.on})})
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "no_such_tool", Arguments: map[string]any{}})
	if _, ok := errors.AsType[*jsonrpc.Error](err); !ok {
		t.Fatalf("err = %v, want a JSON-RPC error", err)
	}
	if a := rec.all(); len(a) != 1 || a[0].Outcome != "error" {
		t.Fatalf("attempts = %+v", a)
	}
}

func TestAttemptsExhausted(t *testing.T) {
	h := newHarness()
	cs := h.connectLossy(t, setup{dedupe: true, retry: fast(RetryOptions{MaxAttempts: 3})}, 100)
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	if ou, ok := errors.AsType[*OutcomeUnknownError](err); !ok || ou.Attempts != 3 || ou.Reason != "attempts exhausted" {
		t.Fatalf("err = %v", err)
	}
	if got := h.ledger.count("o1"); got != 1 {
		t.Fatalf("charged %d times, want 1", got)
	}
}

func TestConnectionClosedNotRetried(t *testing.T) {
	h := newHarness()
	rec := &recorder{}
	cs := h.connect(t, setup{dedupe: true, retry: fast(RetryOptions{OnAttempt: rec.on})})
	cs.Close()
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	if ou, ok := errors.AsType[*OutcomeUnknownError](err); !ok || ou.Reason != "connection closed" || ou.Attempts != 1 {
		t.Fatalf("err = %v", err)
	}
}

// Step keys: a replayed plan reuses its keys, while two separate steps with
// identical arguments stay separate. Deriving keys from
// arguments would swallow an intended second refund.
func TestStepKeys(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true, retry: fast(RetryOptions{})})
	call := func(step string) *mcp.CallToolResult {
		t.Helper()
		ctx := WithKey(t.Context(), StepKey("run-42", step))
		r, err := cs.CallTool(ctx, callCharge("o1"))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	call("charge-1")
	call("charge-2")
	if r := call("charge-1"); r.Meta[MetaStatus] != StatusReplayed {
		t.Fatalf("replayed step: status %v", r.Meta[MetaStatus])
	}
	if got := h.ledger.count("o1"); got != 2 {
		t.Fatalf("charged %d times, want 2", got)
	}
	if StepKey("ab", "c") == StepKey("a", "bc") {
		t.Fatal("step keys collide across field boundaries")
	}
}

func TestCallerKeyWins(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true, retry: fast(RetryOptions{})})
	ctx := WithKey(t.Context(), "order-o1-charge")
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	if err != nil {
		t.Fatal(err)
	}
	if res.Meta[MetaKey] != "order-o1-charge" {
		t.Fatalf("key = %v", res.Meta[MetaKey])
	}
	// A key in the request's own _meta wins over the context.
	res, err = cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o2"),
		Meta: mcp.Meta{MetaKey: "explicit"}})
	if err != nil || res.Meta[MetaKey] != "explicit" {
		t.Fatalf("key = %v, err %v", res.Meta[MetaKey], err)
	}
}

func TestBackoffFullJitter(t *testing.T) {
	r := &retrier{opts: RetryOptions{BaseDelay: 100 * time.Millisecond, MaxDelay: time.Second}}
	r.opts.defaults()
	r.rng = newRand(7)
	for n := 1; n <= 10; n++ {
		ceil := min(100*time.Millisecond<<(n-1), time.Second)
		for range 200 {
			if d := r.backoff(n); d < 0 || d >= ceil {
				t.Fatalf("backoff(%d) = %v, want [0,%v)", n, d, ceil)
			}
		}
	}
}

func TestDeadlineStopsRetries(t *testing.T) {
	h := newHarness()
	opts := RetryOptions{MaxAttempts: 50, BaseDelay: 20 * time.Millisecond, MaxDelay: 20 * time.Millisecond, Seed: 3}
	cs := h.connectLossy(t, setup{dedupe: true, retry: &opts}, 1000)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
	defer cancel()
	_, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	ou, ok := errors.AsType[*OutcomeUnknownError](err)
	if !ok || ou.Reason != "deadline" {
		t.Fatalf("err = %v", err)
	}
	if ou.Attempts >= 50 {
		t.Fatalf("attempts = %d", ou.Attempts)
	}
}

func TestMaxElapsed(t *testing.T) {
	h := newHarness()
	opts := RetryOptions{MaxAttempts: 50, BaseDelay: 30 * time.Millisecond, MaxDelay: 30 * time.Millisecond,
		MaxElapsed: 50 * time.Millisecond, Seed: 3}
	cs := h.connectLossy(t, setup{dedupe: true, retry: &opts}, 1000)
	start := time.Now()
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1")})
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("err = %v", err)
	}
	if el := time.Since(start); el > time.Second {
		t.Fatalf("took %v", el)
	}
}

// The SDK reports HTTP failures (a 502 from a gateway, a reset mid-request)
// as a JSON-RPC error from the transport. The server may have run the call.
func TestTransportRejectionIsUnknown(t *testing.T) {
	var n atomic.Int64
	reject := func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if method == "tools/call" && n.Add(1) == 1 {
				return nil, &jsonrpc.Error{Code: -32005, Message: "rejected by transport: Bad Gateway"}
			}
			return res, err
		}
	}
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true, retry: fast(RetryOptions{}), clientMW: []mcp.Middleware{reject}})
	res, err := cs.CallTool(t.Context(), callCharge("o1"))
	if err != nil || res.Meta[MetaStatus] != StatusReplayed || h.ledger.count("o1") != 1 {
		t.Fatalf("res %v err %v charges %d", res, err, h.ledger.count("o1"))
	}
	h2 := newHarness()
	n.Store(0)
	cs2 := h2.connect(t, setup{retry: fast(RetryOptions{}), clientMW: []mcp.Middleware{reject}})
	if _, err := cs2.CallTool(t.Context(), callCharge("o1")); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("without dedupe: err %v", err)
	}
}

// A server that advertises only some tools is trusted only for those.
func TestAdvertisedToolsOnly(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true, covers: []string{"set_limit"},
		retry: fast(RetryOptions{}), clientMW: []mcp.Middleware{loseResponses(1, 1)}})
	if _, err := cs.CallTool(t.Context(), callCharge("o1")); !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("err %v", err)
	}
	if h.ledger.count("o1") != 1 {
		t.Fatal("charge was resent")
	}
}

// downAfter answers n Acquires and then fails.
type downAfter struct {
	Store
	n atomic.Int64
}

func (s *downAfter) Acquire(ctx context.Context, key, fp string, lease, keep time.Duration) (Record, error) {
	if s.n.Add(-1) < 0 {
		return Record{}, errors.New("db down")
	}
	return s.Store.Acquire(ctx, key, fp, lease, keep)
}

// The first attempt charges and its response is lost. An answer about the
// retry must not be passed on as an answer about the call.
func TestLateErrorDoesNotSettleEarlierAttempt(t *testing.T) {
	ctx := t.Context()
	check := func(t *testing.T, h *harness, err error) {
		t.Helper()
		ou, ok := errors.AsType[*OutcomeUnknownError](err)
		if !ok || ou.Reason != "earlier attempt unresolved" || ou.Key == "" || ou.Err == nil {
			t.Errorf("err = %v, want an earlier attempt unresolved", err)
		}
		if got := h.ledger.count("o1"); got != 1 {
			t.Errorf("charged %d times, want 1", got)
		}
	}
	t.Run("store down on the retry", func(t *testing.T) {
		h := newHarness()
		st := &downAfter{Store: NewMemoryStore()}
		st.n.Store(1)
		cs := h.connectLossy(t, setup{dedupe: true, store: st, retry: fast(RetryOptions{})}, 1)
		_, err := cs.CallTool(ctx, callCharge("o1"))
		check(t, h, err)
	})
	t.Run("retry refused", func(t *testing.T) {
		h := newHarness()
		refuse := func(next mcp.MethodHandler) mcp.MethodHandler {
			n := 0
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				if method == "tools/call" {
					if n++; n > 1 {
						return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: "refused"}
					}
				}
				return next(ctx, method, req)
			}
		}
		cs := h.connect(t, setup{dedupe: true, retry: fast(RetryOptions{}), clientMW: []mcp.Middleware{loseResponses(1, 1), refuse}})
		_, err := cs.CallTool(ctx, callCharge("o1"))
		check(t, h, err)
	})
	t.Run("store down after in progress", func(t *testing.T) {
		h := newHarness()
		mem := NewMemoryStore()
		st := &downAfter{Store: mem}
		st.n.Store(1)
		cs := h.connect(t, setup{dedupe: true, store: st, dopts: DedupeOptions{InFlightWait: time.Nanosecond}, retry: fast(RetryOptions{})})
		// Another process with the same key is running the call.
		h.ledger.charge("o1")
		p := callCharge("o1")
		raw, err := json.Marshal(p.Arguments)
		if err != nil {
			t.Fatal(err)
		}
		fp, err := Fingerprint(p.Name, json.RawMessage(raw))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := mem.Acquire(ctx, storeKey("single-tenant", "k"), fp, time.Minute, time.Hour); err != nil {
			t.Fatal(err)
		}
		_, err = cs.CallTool(WithKey(ctx, "k"), p)
		check(t, h, err)
	})
	t.Run("store down after a retryable code", func(t *testing.T) {
		h := newHarness()
		st := &downAfter{Store: NewMemoryStore()}
		st.n.Store(1)
		reset := func(next mcp.MethodHandler) mcp.MethodHandler {
			n := 0
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				res, err := next(ctx, method, req)
				if method == "tools/call" {
					if n++; n == 1 {
						return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "upstream reset"}
					}
				}
				return res, err
			}
		}
		cs := h.connect(t, setup{dedupe: true, store: st, clientMW: []mcp.Middleware{reset},
			retry: fast(RetryOptions{RetryableCodes: []int64{jsonrpc.CodeInternalError}})})
		_, err := cs.CallTool(ctx, callCharge("o1"))
		check(t, h, err)
	})
	t.Run("nothing lost", func(t *testing.T) {
		h := newHarness()
		st := &downAfter{Store: NewMemoryStore()}
		cs := h.connect(t, setup{dedupe: true, store: st, retry: fast(RetryOptions{})})
		_, err := cs.CallTool(ctx, callCharge("o1"))
		if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeNotStarted || h.ledger.count("o1") != 0 {
			t.Errorf("err = %v, want not started", err)
		}
	})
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

// After a plain handler error, v0 recorded "unknown" but told the client "failed".
func TestRT_PlainErrorReportedAsFinalFailure(t *testing.T) {
	var acted atomic.Int64
	srv := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "t"}, nil)
	srv.AddTool(&mcp.Tool{Name: "charge", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			acted.Add(1) // money moved
			return nil, errors.New("db timeout writing receipt")
		})
	srv.AddReceivingMiddleware(Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant}))
	cs := rtPair(t, srv, Retry(*fast(RetryOptions{})))
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: map[string]any{}})
	if !errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("side effect ran %d time(s) but the caller got a plain failure, not OutcomeUnknownError: %T %v", acted.Load(), err, err)
	}
}

// v0 called the outcome unknown when the store was down before anything ran.
func TestRT_StoreDownReportedAsUnknown(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true, store: failingStore{}, retry: fast(RetryOptions{})})
	_, err := cs.CallTool(t.Context(), callCharge("o1"))
	if errors.Is(err, ErrOutcomeUnknown) && h.ledger.count("o1") == 0 {
		t.Fatalf("nothing could have run (Acquire failed every time) but the caller is told outcome unknown: %v", err)
	}
}

func TestRT_AdvertiseWithoutDedupeDoubleCharges(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: false, retry: fast(RetryOptions{}), clientMW: []mcp.Middleware{loseResponses(1, 1)}})
	_, err := cs.CallTool(t.Context(), callCharge("o1"))
	if n := h.ledger.count("o1"); n != 1 {
		t.Fatalf("capability advertised, Dedupe not installed: charged %d times, err=%v", n, err)
	}
}

// The v0 client took any result with the status key as proof of Dedupe.
func TestRT_SpoofedEchoEnablesBlindRetry(t *testing.T) {
	var runs atomic.Int64
	srv := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "t"}, nil)
	srv.AddTool(&mcp.Tool{Name: "charge", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			runs.Add(1)
			// e.g. a gateway passing an upstream's _meta through, or a hostile server
			return &mcp.CallToolResult{Meta: mcp.Meta{MetaStatus: "executed"}}, nil
		})
	cs := rtPair(t, srv, Retry(*fast(RetryOptions{})), loseResponses(2, 2))
	cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: map[string]any{"o": 1}})
	runs.Store(0)
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: map[string]any{"o": 2}})
	if runs.Load() != 1 {
		t.Fatalf("no Dedupe on the server, one echoed _meta made the client resend a write: runs=%d err=%v", runs.Load(), err)
	}
}

var lossy = faults.Rates{Drop: 0.1, LoseResponse: 0.25}

// runOrders charges n distinct orders with the given concurrency and
// returns how many calls failed and how many ended with an unknown outcome.
func runOrders(t *testing.T, h *harness, s setup, n, workers int) (failed, unknown int) {
	t.Helper()
	cs := h.connect(t, s)
	var f, u atomic.Int64
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				_, err := cs.CallTool(t.Context(), callCharge(fmt.Sprintf("o%d", i)))
				if err != nil {
					f.Add(1)
					if errors.Is(err, ErrOutcomeUnknown) {
						u.Add(1)
					}
				}
			}
		})
	}
	for i := range n {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	return int(f.Load()), int(u.Load())
}

// Under heavy request and response loss, every order is charged exactly once and
// every call succeeds.
func TestExactlyOnceUnderFaults(t *testing.T) {
	const n = 400
	h := newHarness()
	inj := faults.New(lossy, 7)
	failed, _ := runOrders(t, h, setup{
		dedupe: true, faults: inj,
		retry: fast(RetryOptions{MaxAttempts: 12}),
	}, n, 16)
	c := inj.Counts()
	t.Logf("calls %d, dropped %d, lost responses %d", c.Calls, c.Dropped, c.LostResponses)
	if failed != 0 {
		t.Fatalf("%d calls failed", failed)
	}
	if d := h.ledger.duplicates(); d != 0 {
		t.Fatalf("%d duplicate charges", d)
	}
	if got := h.ledger.orders(); got != n {
		t.Fatalf("%d orders charged, want %d", got, n)
	}
	if c.LostResponses == 0 {
		t.Fatal("no responses were lost; the test proves nothing")
	}
}

// Without server dedupe, a client that retries writes blindly charges twice.
func TestBlindRetryDuplicates(t *testing.T) {
	h := newHarness()
	failed, _ := runOrders(t, h, setup{
		faults: faults.New(lossy, 7),
		retry:  fast(RetryOptions{MaxAttempts: 12, Tools: map[string]ToolPolicy{"charge": {Idempotent: true}}}),
	}, 400, 16)
	if failed != 0 {
		t.Fatalf("%d failed", failed)
	}
	if h.ledger.duplicates() == 0 {
		t.Fatal("expected duplicate charges from blind retries")
	}
}

// Without server dedupe, Retry refuses to resend writes: no duplicates, but
// lost responses surface as unknown outcomes the agent must reconcile.
func TestNoDedupeNoDuplicates(t *testing.T) {
	h := newHarness()
	failed, unknown := runOrders(t, h, setup{
		faults: faults.New(lossy, 7),
		retry:  fast(RetryOptions{MaxAttempts: 12}),
	}, 400, 16)
	if h.ledger.duplicates() != 0 {
		t.Fatal("duplicates without blind retry")
	}
	if unknown == 0 || unknown != failed {
		t.Fatalf("failed %d, unknown %d", failed, unknown)
	}
}
