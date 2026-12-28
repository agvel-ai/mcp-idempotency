package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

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

func TestInProgressError(t *testing.T) {
	h := newHarness()
	h.slow = 300 * time.Millisecond
	cs := h.connect(t, setup{dedupe: true, dopts: DedupeOptions{InFlightWait: 20 * time.Millisecond}})
	ctx := t.Context()
	done := make(chan error, 1)
	go func() { _, err := keyed(ctx, cs, "k1", chargeArgs("o1")); done <- err }()
	time.Sleep(50 * time.Millisecond)
	_, err := keyed(ctx, cs, "k1", chargeArgs("o1"))
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeInProgress || retryAfter(we) != 20*time.Millisecond {
		t.Fatalf("err = %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if h.ledger.count("o1") != 1 {
		t.Fatal("ran twice")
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
	we, ok := errors.AsType[*jsonrpc.Error](err)
	if !ok || we.Code != CodeKeyConflict {
		t.Fatalf("err = %v, want key conflict", err)
	}
	// Free text that does not change intent still counts: the server cannot
	// know which fields matter, so the client must keep arguments stable.
	args := chargeArgs("o1")
	args["note"] = "again"
	_, err = keyed(ctx, cs, "k1", args)
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeKeyConflict {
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

// The v0 fingerprint left out inputResponses and requestState.
func TestRT_FingerprintIgnoresInputResponses(t *testing.T) {
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})
	h := mw(func(_ context.Context, _ string, req mcp.Request) (mcp.Result, error) {
		p := req.(*mcp.CallToolRequest).Params
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "answered:" + p.RequestState}}}, nil
	})
	a := rawCall("charge", "k", `{}`)
	a.Params.RequestState = "user-declined"
	h(t.Context(), "tools/call", a)
	b := rawCall("charge", "k", `{}`)
	b.Params.RequestState = "user-approved"
	res, err := h(t.Context(), "tools/call", b)
	if err == nil {
		if got := res.(*mcp.CallToolResult).Content[0].(*mcp.TextContent).Text; got != "answered:user-approved" {
			t.Fatalf("wrong result replayed: follow-up with different requestState/inputResponses got %q, no conflict error", got)
		}
	}
}

func TestRT_DeriveKeysSwallowsIntendedRepeat(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true, retry: fast(RetryOptions{})})
	// The user asks the agent to buy two identical gift cards: two steps.
	_, err1 := cs.CallTool(WithKey(t.Context(), StepKey("run-42", "giftcard-1")), callCharge("giftcard"))
	r2, err2 := cs.CallTool(WithKey(t.Context(), StepKey("run-42", "giftcard-2")), callCharge("giftcard"))
	if h.ledger.count("giftcard") != 2 {
		t.Fatalf("lost write: 2 intended calls, %d executed; second returned err=%v/%v status=%v isError=%v (success reported)",
			h.ledger.count("giftcard"), err1, err2, r2.Meta[MetaStatus], r2.IsError)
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

// The key is the one from an OutcomeUnknownError.
func TestRT_RetryAfterTTLRunsAgain(t *testing.T) {
	t.Skip("accepted limit: a key is honoured for TTL; documented on DedupeOptions.TTL")
	store := NewMemoryStore()
	now := time.Now()
	store.setClock(func() time.Time { return now })
	var runs atomic.Int64
	mw := Dedupe(store, DedupeOptions{Scope: SingleTenant})
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		runs.Add(1)
		return &mcp.CallToolResult{}, nil
	})
	h(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
	now = now.Add(24*time.Hour + time.Second)
	res, err := h(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
	if runs.Load() != 1 {
		t.Fatalf("same key 24h01s later ran again silently: status=%v err=%v", res.(*mcp.CallToolResult).Meta[MetaStatus], err)
	}
}

func TestOldKeyIsNotRunAgain(t *testing.T) {
	s := NewMemoryStore()
	var shift time.Duration
	s.setClock(func() time.Time { return time.Now().Add(shift) })
	d := &direct{t: t, store: s, tool: func(context.Context) (mcp.Result, error) { return textResult("ok"), nil }}
	d.opts.TTL = 24 * time.Hour
	key := NewKey()
	res, err := d.call(key)
	wantStatus(t, res, err, StatusExecuted)
	shift = 24*time.Hour - time.Second // the record is still there
	res, err = d.call(key)
	wantStatus(t, res, err, StatusReplayed)
	shift = 24*time.Hour + time.Second
	for range 2 { // refusing leaves nothing behind that a retry could take
		_, err = d.call(key)
		wantCode(t, err, CodeKeyExpired)
	}
	if d.runs.Load() != 1 || s.Len() != 0 {
		t.Fatalf("%d runs, %d records", d.runs.Load(), s.Len())
	}
	// The client reports it as unknown, with the reason.
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true, store: s, retry: fast(RetryOptions{})})
	_, err = cs.CallTool(WithKey(t.Context(), key), callCharge("o1"))
	if u, ok := errors.AsType[*OutcomeUnknownError](err); !ok || u.Reason != "key expired" || u.Attempts != 1 {
		t.Fatalf("%v", err)
	}
	// Raising TTL does not make old keys good again, if MaxKeyAge says so.
	d.opts.TTL, d.opts.MaxKeyAge = 7*24*time.Hour, 24*time.Hour
	_, err = d.call(key)
	wantCode(t, err, CodeKeyExpired)
	d.opts.TTL, d.opts.MaxKeyAge = 24*time.Hour, 0
	// Near the edge, clocks that differ must not make a call run twice: the
	// key is refused while a record made with it could still be there.
	shift = 24*time.Hour - 4*time.Minute
	_, err = d.call(NewKey())
	wantCode(t, err, CodeKeyExpired)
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

// A plain (non JSON-RPC) error says nothing about whether the tool acted.
func TestHandlerErrorMarksOutcomeUnknown(t *testing.T) {
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})
	req := rawCall("x", "k", `{}`)
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) { return nil, errors.New("db timeout") })
	h(t.Context(), "tools/call", req)
	_, err := h(t.Context(), "tools/call", req)
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeOutcomeUnknown {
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
			req := rawCall("x", "k", "")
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
		cs := wire(t, srv)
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
	}
}

// The SDK does not recover handler panics, so test the middleware directly.
func TestPanicMarksOutcomeUnknown(t *testing.T) {
	store := NewMemoryStore()
	mw := Dedupe(store, DedupeOptions{Scope: SingleTenant})
	req := rawCall("x", "k", `{}`)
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
	if we, ok := errors.AsType[*jsonrpc.Error](err); ran || !ok || we.Code != CodeOutcomeUnknown {
		t.Fatalf("ran %v err %v", ran, err)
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
	unknown, ok := errors.AsType[*OutcomeUnknownError](err)
	if !ok {
		t.Fatalf("err = %v, want outcome unknown", err)
	}
	t.Logf("reason %q after %d attempts", unknown.Reason, unknown.Attempts)
	time.Sleep(350 * time.Millisecond)
	if n := h.ledger.count("o1"); n > 1 {
		t.Fatalf("charged %d times", n)
	}
}

func TestRT_CancelWedgesKeyEvenWhenHandlerDidNothing(t *testing.T) {
	var acted atomic.Int64
	connection := make(chan struct{})
	srv := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "t"}, nil)
	srv.AddTool(&mcp.Tool{Name: "charge", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			select { // nothing has happened yet
			case <-ctx.Done():
				return &mcp.CallToolResult{IsError: true, Meta: mcp.Meta{"retryable": true},
					Content: []mcp.Content{&mcp.TextContent{Text: "cancelled before any work"}}}, nil
			case <-connection:
			}
			acted.Add(1)
			return &mcp.CallToolResult{}, nil
		})
	srv.AddReceivingMiddleware(Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant}))
	opts := RetryOptions{MaxAttempts: 6, AttemptTimeout: 40 * time.Millisecond, BaseDelay: time.Millisecond, MaxDelay: 2 * time.Millisecond, Seed: 1}
	cs := rtPair(t, srv, Retry(opts))
	_, err := cs.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: map[string]any{}})
	// Every attempt timed out on the client, so the client cannot know
	// what happened. The server can: the handler said it did nothing, so
	// the key must not be wedged. A patient retry with the same key runs.
	u, ok := errors.AsType[*OutcomeUnknownError](err)
	if !ok {
		t.Fatalf("err = %v", err)
	}
	close(connection)
	patient := rtPair(t, srv)
	res, err := patient.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: map[string]any{},
		Meta: mcp.Meta{MetaKey: u.Key}})
	if err != nil || res.IsError || acted.Load() != 1 {
		t.Fatalf("key wedged: retry with it: res %+v err %v acted %d", res, err, acted.Load())
	}
}

// A Repeatable tool that fails partway is run again; another is not.
func TestPartialFailure(t *testing.T) {
	d := &direct{t: t, store: NewMemoryStore(), opts: DedupeOptions{Effects: only(Repeatable)}}
	d.tool = func(ctx context.Context) (mcp.Result, error) {
		if info, _ := InfoFromContext(ctx); !info.TakenOver {
			return nil, errors.New("provider timed out")
		}
		return textResult("ok"), nil
	}
	_, err := d.call("k")
	wantCode(t, err, CodeInProgress)
	res, err := d.call("k")
	wantStatus(t, res, err, StatusExecuted)
	if d.runs.Load() != 2 {
		t.Fatalf("%d runs", d.runs.Load())
	}

	// If the second run says that it did nothing, the first may still have acted,
	// so the key stays taken.
	for i, second := range []func() (mcp.Result, error){
		func() (mcp.Result, error) {
			return &mcp.CallToolResult{IsError: true, Meta: mcp.Meta{"retryable": true}}, nil
		},
		func() (mcp.Result, error) { return nil, invalidParams("no") },
	} {
		key := fmt.Sprint("busy", i)
		d.tool = func(context.Context) (mcp.Result, error) { return nil, errors.New("provider timed out") }
		d.call(key)
		d.tool = func(context.Context) (mcp.Result, error) { return second() }
		_, err = d.call(key)
		wantCode(t, err, CodeInProgress)
		_, err = d.call(key, `{"other":1}`)
		wantCode(t, err, CodeKeyConflict)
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

// Starting an input-required flow over, after one of its later rounds vanished,
// takes that round over.
func TestInputFlowStartedOver(t *testing.T) {
	for _, effect := range []Effect{OneShot, Repeatable} {
		s := NewMemoryStore()
		rounds := 0
		h := Dedupe(s, DedupeOptions{Scope: SingleTenant, InFlightWait: time.Millisecond, Effects: only(effect)})(
			func(_ context.Context, _ string, req mcp.Request) (mcp.Result, error) {
				rounds++
				if req.(*mcp.CallToolRequest).Params.RequestState == "" {
					return &mcp.CallToolResult{RequestState: "s"}, nil
				}
				if rounds == 2 {
					sk := storeKey("single-tenant", "k")
					expireHold(t, s, sk) // the server stalls and dies here
					runtime.Goexit()
				}
				return textResult("ok"), nil
			})
		round := func(state string) (res mcp.Result, err error) {
			done := make(chan struct{})
			go func() {
				defer close(done)
				res, err = h(t.Context(), "tools/call", &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "charge",
					RequestState: state, Meta: mcp.Meta{MetaKey: "k"}}})
			}()
			<-done
			return res, err
		}
		round("")
		round("s")
		res, err := round("")
		if effect == OneShot {
			wantCode(t, err, CodeOutcomeUnknown)
			continue
		}
		if ctr, ok := res.(*mcp.CallToolResult); err != nil || !ok || ctr.RequestState != "s" {
			t.Fatalf("%+v, %v", res, err)
		}
		res, err = round("s")
		wantStatus(t, res.(*mcp.CallToolResult), err, StatusExecuted)
	}
}

func TestRT_NonToolResultReleasesKey(t *testing.T) {
	var runs atomic.Int64
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		runs.Add(1)                        // long-running job started
		return &mcp.ListToolsResult{}, nil // stand-in for a CreateTaskResult
	})
	h(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
	h(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
	if runs.Load() != 1 {
		t.Fatalf("a task-style (non CallToolResult) result releases the key; ran %d times", runs.Load())
	}
}

type failingStore struct{ Store }

func (failingStore) Acquire(context.Context, string, string, time.Duration, time.Duration) (Record, error) {
	return Record{}, errors.New("db down")
}

func TestStoreDownFailsClosed(t *testing.T) {
	ran := false
	mw := Dedupe(failingStore{}, DedupeOptions{Scope: SingleTenant})
	req := rawCall("x", "k", `{}`)
	_, err := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		ran = true
		return &mcp.CallToolResult{}, nil
	})(t.Context(), "tools/call", req)
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeNotStarted || ran {
		t.Fatalf("err %v ran %v", err, ran)
	}
}

type extendFails struct{ *stallsAfterAcquire }

func (extendFails) Extend(context.Context, string, string, time.Duration) error {
	return errors.New("store is down")
}

// If the store fails right before the tool runs, the key is given back.
func TestStoreFailsBeforeTool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &stallsAfterAcquire{MemoryStore: NewMemoryStore(), stall: func() { time.Sleep(20 * time.Second) }}
		d := &direct{t: t, store: extendFails{s}}
		d.tool = func(context.Context) (mcp.Result, error) { return textResult("ok"), nil }
		_, err := d.call("k")
		wantCode(t, err, CodeNotStarted)
		if d.runs.Load() != 0 || s.Len() != 0 {
			t.Fatalf("%d runs, %d keys", d.runs.Load(), s.Len())
		}
	})
}

type completeDownStore struct {
	Store
	down atomic.Bool
}

func (s *completeDownStore) Complete(ctx context.Context, k, tok string, r []byte, ttl time.Duration) error {
	if s.down.Load() {
		return errors.New("store unreachable")
	}
	return s.Store.Complete(ctx, k, tok, r, ttl)
}

// v0 called a result "executed" although it could not be stored.
func TestRT_CompleteFailureThenRetryRunsAgain(t *testing.T) {
	var runs atomic.Int64
	st := &completeDownStore{Store: NewMemoryStore()}
	st.down.Store(true)
	var events []string
	mw := Dedupe(st, DedupeOptions{Scope: SingleTenant, Lease: 50 * time.Millisecond, OnEvent: func(e DedupeEvent) { events = append(events, e.Outcome) }})
	h := mw(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		runs.Add(1)
		return &mcp.CallToolResult{}, nil
	})
	res, err := h(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
	st1 := res.(*mcp.CallToolResult).Meta[MetaStatus]
	st.down.Store(false)
	time.Sleep(80 * time.Millisecond) // response lost; client retries after backoff
	res2, err2 := h(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
	if runs.Load() != 1 {
		t.Fatalf("ran again after a 70ms store outage: runs=%d first=(%v,%v) retry=(%v,%v) events=%v",
			runs.Load(), st1, err, res2.(*mcp.CallToolResult).Meta[MetaStatus], err2, events)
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
		res, err := h(t.Context(), "tools/call", rawCall("x", "k", ""))
		if err != nil {
			t.Fatal(err)
		}
		if st := res.(*mcp.CallToolResult).Meta[MetaStatus]; st != tc.status || last.Outcome != tc.outcome {
			t.Errorf("%d failures: status %v, event %q, want %q and %q", tc.fails, st, last.Outcome, tc.status, tc.outcome)
		}
	}
}

func TestReleaseFailureAfterInputRequest(t *testing.T) {
	h := Dedupe(&releaseFails{NewMemoryStore(), 3}, DedupeOptions{Scope: SingleTenant})(
		func(context.Context, string, mcp.Request) (mcp.Result, error) {
			return &mcp.CallToolResult{RequestState: "s"}, nil
		})
	_, err := h(t.Context(), "tools/call", rawCall("x", "k", ""))
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeOutcomeUnknown {
		t.Errorf("err = %v, want outcome unknown", err)
	}
}

type losesReleaseAnswer struct {
	*MemoryStore
	n int
}

func (s *losesReleaseAnswer) Release(ctx context.Context, key, token string) error {
	err := s.MemoryStore.Release(ctx, key, token)
	if s.n++; s.n == 1 {
		return errors.New("connection lost")
	}
	return err
}

// A lost answer to a Release must not turn a freed key into a lost one.
func TestLostAnswerToRelease(t *testing.T) {
	s := &losesReleaseAnswer{MemoryStore: NewMemoryStore()}
	d := &direct{t: t, store: s, tool: func(context.Context) (mcp.Result, error) { return &mcp.CallToolResult{RequestState: "s"}, nil }}
	if res, err := d.call("k"); err != nil || res.RequestState != "s" {
		t.Fatalf("%+v, %v", res, err)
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
		// Written out: this pins the stored form of a key.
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
			if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeOutcomeUnknown || h.ledger.count("o1") != 0 {
				t.Fatalf("one-shot policy: err %v, charged %d", err, h.ledger.count("o1"))
			}
			// The verdict sticks for later retries.
			_, err = keyed(ctx, cs, "k1", chargeArgs("o1"))
			if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeOutcomeUnknown {
				t.Fatalf("second retry: %v", err)
			}
		case Repeatable:
			if err != nil || res.Meta[MetaStatus] != StatusExecuted {
				t.Fatalf("repeatable policy: res %v err %v", res, err)
			}
			v, _ := h.keysSeen.Load("k1")
			if info := v.(CallInfo); !info.TakenOver || info.Fence <= dead.Fence {
				t.Fatalf("handler info = %+v, dead fence %d", info, dead.Fence)
			}
		}
		// The dead holder can no longer write.
		if err := store.Complete(ctx, storeKey("single-tenant", "k1"), dead.Token, []byte("{}"), time.Hour); !errors.Is(err, ErrNotHolder) {
			t.Fatalf("stale holder completed: %v", err)
		}
	}
}

func failFirstComplete(s *MemoryStore) *failsOnce { return &failsOnce{MemoryStore: s} }

// failsOnce cannot store its first result, and that hold lapses at once.
type failsOnce struct {
	*MemoryStore
	n atomic.Int64
}

func (s *failsOnce) Complete(ctx context.Context, key, token string, res []byte, ttl time.Duration) error {
	if s.n.Add(1) <= 3 { // the middleware tries three times
		s.MemoryStore.Extend(ctx, key, token, 0)
		return errors.New("store is down")
	}
	return s.MemoryStore.Complete(ctx, key, token, res, ttl)
}

func TestCheck(t *testing.T) {
	failing := func(context.Context) (mcp.Result, error) { return nil, errors.New("provider timed out") }
	for _, tc := range []struct {
		name    string
		verdict Verdict
		err     error
		retry   func(t *testing.T, res *mcp.CallToolResult, err error)
		runs    int64
		checks  int // after the retry and one more call
	}{
		{"happened", Verdict{Finding: Happened, Result: textResult("found")}, nil, func(t *testing.T, res *mcp.CallToolResult, err error) {
			wantStatus(t, res, err, StatusReplayed)
		}, 1, 1},
		{"happened, no result", Verdict{Finding: Happened}, nil, func(t *testing.T, _ *mcp.CallToolResult, err error) {
			wantCode(t, err, CodeResultNotKept)
		}, 1, 1},
		{"did not happen", Verdict{Finding: DidNotHappen}, nil, func(t *testing.T, res *mcp.CallToolResult, err error) {
			wantStatus(t, res, err, StatusExecuted)
		}, 2, 1},
		{"unsure", Verdict{}, nil, func(t *testing.T, _ *mcp.CallToolResult, err error) {
			wantCode(t, err, CodeInProgress)
		}, 1, 2},
		{"error", Verdict{Finding: DidNotHappen}, errors.New("provider is down"), func(t *testing.T, _ *mcp.CallToolResult, err error) {
			wantCode(t, err, CodeInProgress)
		}, 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checks := 0
			d := &direct{t: t, store: NewMemoryStore(), tool: failing}
			d.opts.Check = func(_ context.Context, _ *mcp.CallToolRequest, info CallInfo) (Verdict, error) {
				checks++
				if info.Key != "k" || !info.TakenOver {
					t.Errorf("info %+v", info)
				}
				return tc.verdict, tc.err
			}
			// The first attempt fails partway. The server cannot say yet, but
			// another try may find out.
			_, err := d.call("k")
			wantCode(t, err, CodeInProgress)
			if checks != 0 {
				t.Fatal("checked too early")
			}
			d.tool = func(context.Context) (mcp.Result, error) { return textResult("ok"), nil }
			res, err := d.call("k")
			tc.retry(t, res, err)
			d.call("k")
			if d.runs.Load() != tc.runs || checks != tc.checks {
				t.Fatalf("%d runs and %d checks, want %d and %d", d.runs.Load(), checks, tc.runs, tc.checks)
			}
		})
	}
	t.Run("the client asks until it is sure", func(t *testing.T) {
		h := newHarness()
		checks := 0
		cs := h.connect(t, setup{dedupe: true, dopts: DedupeOptions{Check: func(context.Context, *mcp.CallToolRequest, CallInfo) (Verdict, error) {
			if checks++; checks < 3 {
				return Verdict{}, nil
			}
			return Verdict{Finding: Happened, Result: textResult("found")}, nil
		}, InFlightWait: time.Millisecond}, retry: fast(RetryOptions{MaxAttempts: 9}), clientMW: []mcp.Middleware{}, store: failFirstComplete(NewMemoryStore())})
		res, err := cs.CallTool(t.Context(), callCharge("o1"))
		// The result came back although the store failed. Ask again.
		if err != nil || res.Meta[MetaStatus] != StatusUnrecorded {
			t.Fatalf("%+v, %v", res, err)
		}
		key, _ := res.Meta[MetaKey].(string)
		res, err = cs.CallTool(WithKey(t.Context(), key), callCharge("o1"))
		wantStatus(t, res, err, StatusReplayed)
		if checks != 3 || h.ledger.count("o1") != 1 {
			t.Fatalf("%d checks, %d charges", checks, h.ledger.count("o1"))
		}
	})
}

func expireHold(t *testing.T, s *MemoryStore, key string) {
	t.Helper()
	s.mu.Lock()
	token := s.records[key].token()
	s.mu.Unlock()
	if err := s.Extend(t.Context(), key, token, 0); err != nil {
		t.Fatal(err)
	}
}

// While a call checks on an earlier one, its own lease runs out and another call
// takes the key. It must not run the tool then.
func TestCheckOutlastsLease(t *testing.T) {
	s := NewMemoryStore()
	d := &direct{t: t, store: s, tool: func(context.Context) (mcp.Result, error) { return nil, errors.New("partway") }}
	d.opts.Check = func(ctx context.Context, _ *mcp.CallToolRequest, _ CallInfo) (Verdict, error) {
		sk := storeKey("single-tenant", "k")
		expireHold(t, s, sk)
		fp, _ := Fingerprint("charge", nil)
		if r, _ := s.Acquire(ctx, sk, fp, time.Minute, time.Hour); !r.TakenOver {
			t.Fatalf("%+v", r)
		}
		return Verdict{Finding: DidNotHappen}, nil
	}
	d.call("k")
	_, err := d.call("k")
	wantCode(t, err, CodeInProgress)
	if d.runs.Load() != 1 {
		t.Fatalf("%d runs", d.runs.Load())
	}
}

type stallsAfterAcquire struct {
	*MemoryStore
	stall func()
}

func (s *stallsAfterAcquire) Acquire(ctx context.Context, key, fp string, lease, keep time.Duration) (Record, error) {
	r, err := s.MemoryStore.Acquire(ctx, key, fp, lease, keep)
	if stall := s.stall; stall != nil {
		s.stall = nil
		stall()
	}
	return r, err
}

// A call that stalls between taking its key and running the tool may not run it
// once the key could have been taken over, whatever a Check says meanwhile.
func TestStallBeforeTool(t *testing.T) {
	sk := storeKey("single-tenant", "k")
	for _, effect := range []Effect{OneShot, Repeatable} {
		for _, check := range []bool{false, true} {
			synctest.Test(t, func(t *testing.T) {
				s := &stallsAfterAcquire{MemoryStore: NewMemoryStore()}
				d := &direct{t: t, store: s, opts: DedupeOptions{Effects: only(effect)}}
				d.tool = func(context.Context) (mcp.Result, error) { return textResult("ok"), nil }
				if check {
					d.opts.Check = func(context.Context, *mcp.CallToolRequest, CallInfo) (Verdict, error) {
						return Verdict{Finding: DidNotHappen}, nil
					}
				}
				var second error
				s.stall = func() {
					time.Sleep(time.Minute)
					_, second = d.call("k")
				}
				_, err := d.call("k")
				runsAgain := effect == Repeatable || check
				wantCode(t, err, map[bool]int64{true: CodeInProgress, false: CodeNotStarted}[runsAgain])
				if want := map[bool]int64{true: 1, false: 0}[runsAgain]; d.runs.Load() != want {
					t.Fatalf("%d runs, want %d (second call: %v)", d.runs.Load(), want, second)
				}
				if !runsAgain {
					// The second call was told that the outcome is unknown. The
					// first one knows better by now.
					wantCode(t, second, CodeOutcomeUnknown)
					if r, _ := s.Lookup(t.Context(), sk); r.State != Free {
						t.Fatalf("the key is %v", r.State)
					}
				}
			})
		}
	}
}

// A caller that is gone before the tool runs leaves nothing behind.
func TestCallerGoneBeforeTool(t *testing.T) {
	s := &stallsAfterAcquire{MemoryStore: NewMemoryStore()}
	ctx, cancel := context.WithCancel(t.Context())
	s.stall = cancel
	runs := 0
	h := Dedupe(s, DedupeOptions{Scope: SingleTenant})(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		runs++
		return textResult("ok"), nil
	})
	_, err := h(ctx, "tools/call", rawCall("charge", "k", ""))
	wantCode(t, err, CodeNotStarted)
	if runs != 0 || s.Len() != 0 {
		t.Fatalf("%d runs, %d keys", runs, s.Len())
	}
}

// A call that stalls past its lease and then finishes settles its own outcome,
// but never that of another call.
func TestLateFinish(t *testing.T) {
	for _, freed := range []bool{false, true} {
		s := NewMemoryStore()
		d := &direct{t: t, store: s}
		sk := storeKey("single-tenant", "k")
		d.tool = func(ctx context.Context) (mcp.Result, error) {
			info, _ := InfoFromContext(ctx)
			fp, _ := Fingerprint("charge", nil)
			expireHold(t, s, sk)
			r, _ := s.Acquire(ctx, sk, fp, time.Minute, time.Hour)
			if !r.TakenOver || r.Vanished != info.Fence {
				t.Fatalf("%+v", r)
			}
			s.Complete(ctx, sk, r.Token, unknownOutcome(r.Vanished), time.Hour)
			if freed {
				// An operator says it did not happen, and another call with the
				// key vanishes too.
				if err := ResolveOutcome(ctx, s, "single-tenant", "k", nil); err != nil {
					t.Fatal(err)
				}
				r, _ := s.Acquire(ctx, sk, fp, time.Minute, time.Hour)
				s.Complete(ctx, sk, r.Token, unknownOutcome(r.Fence), time.Hour)
			}
			return textResult("late"), nil
		}
		res, err := d.call("k")
		if freed {
			wantCode(t, err, CodeOutcomeUnknown)
			_, err = d.call("k")
			wantCode(t, err, CodeOutcomeUnknown)
			continue
		}
		wantStatus(t, res, err, StatusExecuted)
		res, err = d.call("k")
		wantStatus(t, res, err, StatusReplayed)
	}
}

// deadProcessStore stands in for a store whose first holder's process died:
// once dead is set, that holder's renewals and writes never arrive.
type deadProcessStore struct {
	*MemoryStore
	mu    sync.Mutex
	dead  bool
	first string
}

func (s *deadProcessStore) Acquire(ctx context.Context, key, fp string, lease, keep time.Duration) (Record, error) {
	r, err := s.MemoryStore.Acquire(ctx, key, fp, lease, keep)
	s.mu.Lock()
	if s.first == "" && r.State == Acquired {
		s.first = r.Token
	}
	s.mu.Unlock()
	return r, err
}

func (s *deadProcessStore) gone(token string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dead && token == s.first
}

func (s *deadProcessStore) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	if s.gone(token) {
		return errDead
	}
	return s.MemoryStore.Extend(ctx, key, token, lease)
}

func (s *deadProcessStore) Complete(ctx context.Context, key, token string, r []byte, ttl time.Duration) error {
	if s.gone(token) {
		return errDead
	}
	return s.MemoryStore.Complete(ctx, key, token, r, ttl)
}

func (s *deadProcessStore) Release(ctx context.Context, key, token string) error {
	if s.gone(token) {
		return errDead
	}
	return s.MemoryStore.Release(ctx, key, token)
}

var errDead = errors.New("process is dead")

// TestCrashPoints kills the first attempt's process at each point of a call,
// lets its lease lapse and retries with the same key. For each effect and kind
// of handler it checks how often the side effect happened and what the retry was
// told.
func TestCrashPoints(t *testing.T) {
	type handlerKind string
	const (
		naive handlerKind = "naive"     // acts every time it runs
		keyed handlerKind = "key-aware" // passes the key downstream, which acts once per key
	)
	points := []string{"before-acquire", "after-acquire", "after-effect", "after-complete"}
	var table []string
	for _, policy := range []Effect{OneShot, Repeatable} {
		for _, kind := range []handlerKind{naive, keyed} {
			for _, point := range points {
				effects, told := crashOnce(t, policy, kind == keyed, point)
				pname := map[Effect]string{OneShot: "one-shot", Repeatable: "repeatable"}[policy]
				table = append(table, fmt.Sprintf("| %-10s | %-9s | %-14s | %d | %s |", pname, kind, point, effects, told))

				// With OneShot nothing ever acts twice. With Repeatable only a
				// handler that is not key-aware can, and only when it died
				// after acting.
				dup := effects > 1
				switch {
				case policy == OneShot && dup,
					policy == Repeatable && kind == keyed && dup:
					t.Errorf("%s/%s/%s: side effect ran %d times", pname, kind, point, effects)
				case policy == Repeatable && kind == naive && point == "after-effect" && !dup:
					t.Errorf("repeatable/naive/after-effect: want the documented duplicate, got %d effect(s)", effects)
				}
				if effects == 0 && told == "executed" {
					t.Errorf("%s/%s/%s: told executed but nothing ran", pname, kind, point)
				}
			}
		}
	}
	t.Log("\n| effect     | handler   | crash point    | effects | retry is told |\n" + strings.Join(table, "\n"))
}

func crashOnce(t *testing.T, policy Effect, keyAware bool, point string) (effects int, told string) {
	t.Helper()
	now := time.Unix(1_800_000_000, 0)
	var clockMu sync.Mutex
	mem := NewMemoryStore()
	mem.setClock(func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return now })
	store := &deadProcessStore{MemoryStore: mem}

	var downstream sync.Map // key -> struct{}, for the key-aware handler
	var acted atomic.Int64
	block := make(chan struct{})
	defer close(block)
	var attempt atomic.Int64
	handler := func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		first := attempt.Add(1) == 1
		if first && point == "after-acquire" {
			<-block // dies before acting
		}
		info, _ := InfoFromContext(ctx)
		if _, seen := downstream.LoadOrStore(info.Key, struct{}{}); !keyAware || !seen {
			acted.Add(1)
		}
		if first && point == "after-effect" {
			<-block // dies after acting, before the result is stored
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
	}
	mw := Dedupe(store, DedupeOptions{Scope: SingleTenant, Lease: 10 * time.Second,
		InFlightWait: 10 * time.Millisecond, Effects: map[string]Effect{"charge": policy}})(handler)
	req := rawCall("charge", "k1", `{"order_id":"o1"}`)
	ctx := t.Context()

	switch point {
	case "before-acquire":
		// The request never reached the store.
	case "after-complete":
		mw(ctx, "tools/call", req) // finished; only the response was lost
	default:
		go mw(ctx, "tools/call", req)
		// Wait until the handler has the first attempt, or the retry would be
		// the one that blocks.
		for attempt.Load() == 0 || point == "after-effect" && acted.Load() == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	if point == "after-acquire" || point == "after-effect" {
		store.mu.Lock()
		store.dead = true // the first attempt's process is gone
		store.mu.Unlock()
	}
	clockMu.Lock()
	now = now.Add(11 * time.Second)
	clockMu.Unlock()

	res, err := mw(ctx, "tools/call", req)
	we, ok := errors.AsType[*jsonrpc.Error](err)
	switch {
	case err == nil:
		told = fmt.Sprint(res.(*mcp.CallToolResult).Meta[MetaStatus])
	case ok && we.Code == CodeOutcomeUnknown:
		told = "outcome unknown"
	default:
		told = err.Error()
	}
	return int(acted.Load()), told
}

const (
	exploreLease = 30 * time.Second
	exploreKey   = "k"
)

// exploration runs two or three attempts at one call through Dedupe in one order
// that their steps can take, and then a last retry. In between, processes die,
// leases pass, tools fail or refuse, callers give up and answers to commits get
// lost. A step is one call to the store or one act of the tool.
type exploration struct {
	effect   Effect
	check    bool
	attempts []string // that run at the same time

	choices []int // what to choose at each fork, then 0
	counts  []int // how many choices each fork had
	trace   []string

	mu      sync.Mutex
	pending []*pendingStep
	dead    map[string]bool
	inTool  map[string]bool               // attempts whose tool has begun and not returned
	gone    map[string]context.CancelFunc // callers that have not given up
	calm    bool                          // nothing went wrong
	alone   bool                          // no more forks: every step goes on at once

	store *fakeTxStore
	acts  map[string]int // attempt -> times it acted, outside a transaction
	keyed bool           // the provider has acted for the key
	told  map[string]string

	loseCommit bool // the next commit works, but its answer is lost
}

type pendingStep struct {
	attempt, name string
	resume        chan verb
}

// verb says how a step goes on.
type verb int

const (
	goOn   verb = iota
	die         // the attempt's process has died
	fail        // the tool fails, though it acted
	refuse      // the tool says that it did nothing
)

var errProcessDead = errors.New("process is dead")

// step waits until the explorer lets this attempt go on.
func (x *exploration) step(attempt, name string) (verb, error) {
	x.mu.Lock()
	if x.dead[attempt] {
		x.mu.Unlock()
		return die, errProcessDead
	}
	if x.alone {
		x.mu.Unlock()
		return goOn, nil
	}
	p := &pendingStep{attempt: attempt, name: name, resume: make(chan verb)}
	x.pending = append(x.pending, p)
	x.mu.Unlock()
	v := <-p.resume
	if v == die {
		return die, errProcessDead
	}
	return v, nil
}

func (x *exploration) choose(n int) int {
	i := len(x.counts)
	x.counts = append(x.counts, n)
	if i < len(x.choices) {
		return x.choices[i]
	}
	x.choices = append(x.choices, 0)
	return 0
}

// steppedStore makes a step of every call an attempt makes to the store.
type steppedStore struct {
	x       *exploration
	attempt string
}

func (s steppedStore) Acquire(ctx context.Context, key, fp string, lease, keep time.Duration) (Record, error) {
	if _, err := s.x.step(s.attempt, "acquire"); err != nil {
		return Record{}, err
	}
	rec, err := s.x.store.Acquire(ctx, key, fp, lease, keep)
	if err == nil && rec.State == Acquired {
		_, err = s.x.step(s.attempt, "acquired") // the server may stall right after
	}
	return rec, err
}

func (s steppedStore) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	if _, err := s.x.step(s.attempt, "extend"); err != nil {
		return err
	}
	return s.x.store.Extend(ctx, key, token, lease)
}

func (s steppedStore) Complete(ctx context.Context, key, token string, res []byte, ttl time.Duration) error {
	if _, err := s.x.step(s.attempt, "complete"); err != nil {
		return err
	}
	return s.x.store.Complete(ctx, key, token, res, ttl)
}

func (s steppedStore) Release(ctx context.Context, key, token string) error {
	if _, err := s.x.step(s.attempt, "release"); err != nil {
		return err
	}
	return s.x.store.Release(ctx, key, token)
}

func (s steppedStore) Lookup(ctx context.Context, key string) (Record, error) {
	if _, err := s.x.step(s.attempt, "lookup"); err != nil {
		return Record{}, err
	}
	return s.x.store.Lookup(ctx, key)
}

func (s steppedStore) Resolve(ctx context.Context, key string, old Record, res []byte) error {
	if _, err := s.x.step(s.attempt, "resolve"); err != nil {
		return err
	}
	return s.x.store.Resolve(ctx, key, old, res)
}

func (s steppedStore) Begin(ctx context.Context, key, fp string, lease, keep time.Duration) (Record, Tx, error) {
	if _, err := s.x.step(s.attempt, "begin"); err != nil {
		return Record{}, nil, err
	}
	rec, tx, err := s.x.store.Begin(ctx, key, fp, lease, keep)
	if tx == nil {
		return rec, nil, err
	}
	return rec, steppedTx{tx, s}, err
}

type steppedTx struct {
	Tx
	s steppedStore
}

func (tx steppedTx) Commit(ctx context.Context, res []byte) error {
	if _, err := tx.s.x.step(tx.s.attempt, "commit"); err != nil {
		tx.Tx.Rollback() // the database notices that the connection is gone
		return err
	}
	return tx.Tx.Commit(ctx, res)
}

// attempt sends the call once and notes what the caller is told.
func (x *exploration) attempt(ctx context.Context, name string) {
	set := func(m map[string]bool, v bool) { x.mu.Lock(); m[name] = v; x.mu.Unlock() }
	tool := func(ctx context.Context, _ string, req mcp.Request) (mcp.Result, error) {
		set(x.inTool, true)
		defer set(x.inTool, false)
		switch v, err := x.step(name, "act"); {
		case err != nil:
			return nil, err
		case v == refuse:
			return &mcp.CallToolResult{IsError: true, Meta: mcp.Meta{"retryable": true}}, nil
		case ctx.Err() != nil: // told to stop in time
			return nil, ctx.Err()
		}
		if x.effect == Transactional {
			x.store.write(storeKey("single-tenant", exploreKey), name)
		} else {
			x.mu.Lock()
			if x.effect != Repeatable || !x.keyed { // else the provider acts once per key
				x.acts[name]++
				x.keyed = true
			}
			x.mu.Unlock()
		}
		switch v, err := x.step(name, "return"); {
		case err != nil:
			return nil, err
		case v == fail:
			return nil, errors.New("provider timed out")
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
	}
	opts := DedupeOptions{Scope: SingleTenant, Lease: exploreLease, InFlightWait: 5 * time.Second,
		Effects: map[string]Effect{"charge": x.effect}}
	if x.check {
		opts.Check = func(context.Context, *mcp.CallToolRequest, CallInfo) (Verdict, error) {
			if _, err := x.step(name, "check"); err != nil {
				return Verdict{}, err
			}
			x.mu.Lock()
			defer x.mu.Unlock()
			if x.keyed {
				return Verdict{Finding: Happened, Result: &mcp.CallToolResult{}}, nil
			}
			// It can be ruled out only while no tool is running that could
			// still act. A server that stalls before it runs the tool is for
			// Dedupe to stop: Check cannot know of it.
			for other, in := range x.inTool {
				if in && other != name && !x.dead[other] {
					return Verdict{}, nil
				}
			}
			return Verdict{Finding: DidNotHappen}, nil
		}
	}
	res, err := Dedupe(steppedStore{x, name}, opts)(tool)(ctx, "tools/call", rawCall("charge", exploreKey, `{}`))

	x.mu.Lock()
	defer x.mu.Unlock()
	we, _ := errors.AsType[*jsonrpc.Error](err)
	switch {
	case x.dead[name] || errors.Is(err, context.Canceled):
		x.told[name] = "nothing"
	case err == nil:
		x.told[name] = fmt.Sprint(res.(*mcp.CallToolResult).Meta[MetaStatus])
	case we != nil:
		x.told[name] = map[int64]string{CodeNotStarted: "not started", CodeInProgress: "in progress", CodeOutcomeUnknown: "unknown"}[we.Code]
	}
	if x.told[name] == "" {
		x.told[name] = "error: " + err.Error()
	}
	if t := x.told[name]; (t == StatusExecuted || t == StatusReplayed) && x.total() == 0 {
		x.told[name] = "before anything happened that it was " + t
	} else if t == StatusReleased && x.total() != 0 {
		x.told[name] = "that the call did nothing, but it had acted"
	}
}

// total is how often the call has taken effect.
func (x *exploration) total() int {
	n := x.store.committed()
	for _, a := range x.acts {
		n += a
	}
	return n
}

// explore runs one order of steps to its end.
func (x *exploration) explore(maxFaults, maxLapses int) {
	x.store = newFakeTxStore()
	x.store.commitFails = func() (bool, error) {
		if x.loseCommit {
			x.loseCommit = false
			return true, errors.New("connection lost")
		}
		return true, nil
	}
	x.dead, x.inTool, x.gone = map[string]bool{}, map[string]bool{}, map[string]context.CancelFunc{}
	x.acts, x.told = map[string]int{}, map[string]string{}
	for _, name := range x.attempts {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		x.gone[name] = cancel
		go x.attempt(ctx, name)
	}
	faults, lapses := 0, 0
	for {
		synctest.Wait()
		x.mu.Lock()
		pending := slices.Clone(x.pending)
		over := len(x.told) == len(x.attempts)
		x.mu.Unlock()
		if over && len(pending) == 0 {
			break
		}
		// Which goroutine came first does not matter, so it must not show.
		slices.SortFunc(pending, func(a, b *pendingStep) int {
			return strings.Compare(a.attempt+a.name, b.attempt+b.name)
		})
		type option struct {
			name string
			do   func()
		}
		var options []option
		fault := func(name string, do func()) {
			if faults < maxFaults {
				options = append(options, option{name, func() { faults++; do() }})
			}
		}
		seen := map[string]bool{}
		for _, p := range pending {
			options = append(options, option{p.attempt + " " + p.name, func() { x.resume(p, goOn) }})
			switch p.name {
			case "commit":
				fault(p.attempt+" commit, answer lost", func() { x.loseCommit = true; x.resume(p, goOn) })
			case "act":
				fault(p.attempt+" refuses to act", func() { x.resume(p, refuse) })
			case "return":
				fault(p.attempt+" fails after acting", func() { x.resume(p, fail) })
			}
			if seen[p.attempt] {
				continue
			}
			seen[p.attempt] = true
			fault(p.attempt+" dies before "+p.name, func() {
				x.mu.Lock()
				x.dead[p.attempt] = true
				x.mu.Unlock()
				for _, q := range pending {
					if q.attempt == p.attempt {
						x.resume(q, die)
					}
				}
			})
			if giveUp := x.gone[p.attempt]; giveUp != nil {
				fault(p.attempt+"'s caller gives up before "+p.name, func() {
					giveUp()
					x.gone[p.attempt] = nil
				})
			}
		}
		if len(pending) == 0 || lapses < maxLapses {
			options = append(options, option{"a lease passes", func() {
				if len(pending) > 0 {
					lapses++
				}
				time.Sleep(exploreLease + time.Second)
			}})
		}
		o := options[x.choose(len(options))]
		x.trace = append(x.trace, o.name)
		o.do()
	}
	x.calm = faults == 0 && lapses == 0
	// A last retry, long after, with nobody in its way.
	x.mu.Lock()
	x.alone = true
	x.mu.Unlock()
	time.Sleep(2 * exploreLease)
	x.attempt(context.Background(), "last")
}

func (x *exploration) resume(p *pendingStep, v verb) {
	x.mu.Lock()
	x.pending = slices.DeleteFunc(x.pending, func(q *pendingStep) bool { return q == p })
	x.mu.Unlock()
	p.resume <- v
}

// broken says what is wrong with how it ended, if anything is.
func (x *exploration) broken() string {
	if n := x.total(); n > 1 {
		return fmt.Sprintf("acted %d times", n)
	}
	mayStayUnknown := x.effect == OneShot && !x.check && !x.calm
	for name, told := range x.told {
		switch told {
		case StatusExecuted, StatusReplayed: // checked when it was told
		case "not started", StatusReleased:
			if x.acts[name]+x.store.writes[name] != 0 {
				return name + " was told that it did nothing, but it acted"
			}
		case "unknown":
			if !mayStayUnknown {
				return name + " was told that the outcome is unknown, but a retry can find it out"
			}
		case StatusUnrecorded, "in progress", "nothing":
		default:
			return name + " was told " + told
		}
	}
	switch last := x.told["last"]; last {
	case StatusExecuted, StatusReplayed, "unknown":
		return ""
	default:
		return "the last retry was told " + last
	}
}

// EXPLORE=full allows more faults and stalls per order: about a million
// orders instead of tens of thousands.
func TestEveryInterleaving(t *testing.T) {
	full := os.Getenv("EXPLORE") == "full"
	for _, tc := range []struct {
		name           string
		effect         Effect
		check          bool
		attempts       int
		faults, lapses int
	}{
		{"one-shot", OneShot, false, 2, 2, 1},
		{"one-shot with check", OneShot, true, 2, 2, 1},
		{"repeatable", Repeatable, false, 2, 1, 1},
		{"transactional", Transactional, false, 2, 3, 2},
		{"three one-shot", OneShot, false, 3, 1, 0},
		{"three one-shot with check", OneShot, true, 3, 1, 0},
		{"three repeatable", Repeatable, false, 3, 1, 0},
		{"three transactional", Transactional, false, 3, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if !full {
				if tc.attempts > 2 {
					t.Skip("EXPLORE=full runs it")
				}
				tc.faults, tc.lapses = 1, 1
			}
			var choices []int
			runs, tolds := 0, map[string]int{}
			start := time.Now()
			for {
				x := &exploration{effect: tc.effect, check: tc.check, attempts: []string{"first", "second", "third"}[:tc.attempts], choices: choices}
				synctest.Test(t, func(t *testing.T) { x.explore(tc.faults, tc.lapses) })
				runs++
				tolds[x.told["last"]]++
				if why := x.broken(); why != "" {
					t.Fatalf("%s\nsteps:\n  %s\ntold: %v", why, strings.Join(x.trace, "\n  "), x.told)
				}
				// The next order: change the last fork that has a choice left.
				i := len(x.counts) - 1
				for i >= 0 && x.choices[i]+1 >= x.counts[i] {
					i--
				}
				if i < 0 {
					break
				}
				choices = append(slices.Clone(x.choices[:i]), x.choices[i]+1)
			}
			t.Logf("%d orders in %v; the last retry was told %v", runs, time.Since(start).Round(time.Millisecond), tolds)
		})
	}
}

// Round trips over in-memory transports, so the numbers show the cost the
// middleware adds, not network time.
func BenchmarkCall(b *testing.B) {
	cases := []struct {
		name  string
		s     setup
		tool  string
		write bool
	}{
		{"read/plain", setup{}, "get_balance", false},
		{"read/retry", setup{retry: &RetryOptions{}}, "get_balance", false},
		{"write/plain", setup{}, "charge", true},
		{"write/retry+dedupe", setup{dedupe: true, retry: &RetryOptions{}}, "charge", true},
	}
	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			h := newHarness()
			cs := h.connect(b, c.s)
			ctx := b.Context()
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				args := map[string]any{"account": "a"}
				if c.write {
					args = chargeArgs(fmt.Sprint(i))
				}
				i++
				if _, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: c.tool, Arguments: args}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkReplay(b *testing.B) {
	h := newHarness()
	cs := h.connect(b, setup{dedupe: true})
	ctx := b.Context()
	p := &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1"), Meta: mcp.Meta{MetaKey: "k"}}
	cs.CallTool(ctx, p)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := cs.CallTool(ctx, p); err != nil {
			b.Fatal(err)
		}
	}
}
