package idempotency

// Regression tests from the adversarial review of v0. Each one demonstrated a
// break in v0 and fails if it comes back. Tests for limits that the design
// accepts are skipped with the reason.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// rtPair is wire, followed by a tools/list.
func rtPair(t testing.TB, srv *mcp.Server, mws ...mcp.Middleware) *mcp.ClientSession {
	t.Helper()
	cs := wire(t, srv, mws...)
	cs.ListTools(t.Context(), nil)
	return cs
}

type extendDownStore struct{ Store }

func (extendDownStore) Extend(context.Context, string, string, time.Duration) error {
	return errors.New("store briefly unreachable")
}
func (s extendDownStore) Wait(k string) <-chan struct{} { return s.Store.(Waiter).Wait(k) }

// A renewal that fails (store blip, GC pause, starved goroutine) lets a
// duplicate take the key over while the first handler is still running.
// Both run, both callers are told "executed", with different results.
func TestRT_LeaseLapseDoubleExecution(t *testing.T) {
	var runs atomic.Int64
	mw := Dedupe(extendDownStore{NewMemoryStore()}, DedupeOptions{Scope: SingleTenant, Lease: 60 * time.Millisecond})
	h := mw(func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		n := runs.Add(1)
		time.Sleep(250 * time.Millisecond) // slow side effect that ignores ctx
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: fmt.Sprintf("charge#%d", n)}}}, nil
	})
	var wg sync.WaitGroup
	out := make([]string, 2)
	for i := range 2 {
		wg.Go(func() {
			time.Sleep(time.Duration(i) * 100 * time.Millisecond)
			res, err := h(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
			if err != nil {
				out[i] = "err:" + err.Error()
				return
			}
			r := res.(*mcp.CallToolResult)
			out[i] = fmt.Sprintf("%s/%v", r.Content[0].(*mcp.TextContent).Text, r.Meta[MetaStatus])
		})
	}
	wg.Wait()
	if runs.Load() != 1 {
		t.Fatalf("handler ran %d times for one key; callers saw %v", runs.Load(), out)
	}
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

func TestRT_TwoReplicasSeparateStores(t *testing.T) {
	t.Skip("accepted limit: every replica must share one store; documented on Store and Dedupe")
	var runs atomic.Int64
	handler := func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		runs.Add(1)
		return &mcp.CallToolResult{}, nil
	}
	a := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})(handler)
	b := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})(handler)
	a(t.Context(), "tools/call", rawCall("charge", "k", `{}`)) // response lost
	res, _ := b(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
	if runs.Load() != 1 {
		t.Fatalf("ran again behind a load balancer: runs=%d, retry status=%v", runs.Load(), res.(*mcp.CallToolResult).Meta[MetaStatus])
	}
}

// Without a scope, v0 stored the raw key, which could equal another tenant's.
func TestRT_ScopeFallthroughCrossTenantReplay(t *testing.T) {
	scope := func(_ context.Context, req *mcp.CallToolRequest) string {
		s, _ := req.Params.Meta["tenant"].(string) // stand-in for a token subject; "" = anonymous
		return s
	}
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: scope})
	h := mw(func(ctx context.Context, _ string, req mcp.Request) (mcp.Result, error) {
		who, _ := req.(*mcp.CallToolRequest).Params.Meta["tenant"].(string)
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "secret-of-" + who}}}, nil
	})
	victim := rawCall("charge", "k", `{}`)
	victim.Params.Meta["tenant"] = "abc"
	h(t.Context(), "tools/call", victim)
	attacker := rawCall("charge", "3:abc|k", `{}`) // anonymous caller, crafted key
	res, err := h(t.Context(), "tools/call", attacker)
	if err != nil {
		return // refused: a caller with no scope gets nothing
	}
	r := res.(*mcp.CallToolResult)
	if got := r.Content[0].(*mcp.TextContent).Text; got == "secret-of-abc" {
		t.Fatalf("anonymous caller got another tenant's result: %q with status %v", got, r.Meta[MetaStatus])
	}
}

func TestRT_DefaultNoScopeCrossSessionReplay(t *testing.T) {
	// There is no default any more: a server must say how callers are
	// separated, or say on purpose that they share one namespace.
	defer func() {
		if recover() == nil {
			t.Fatal("Dedupe without a Scope must refuse to start")
		}
	}()
	Dedupe(NewMemoryStore(), DedupeOptions{})
}

var rtShared = &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}

// v0 set the status on the handler's own result: a key leak here, and a race in
// the next test.
func TestRT_SharedResultLeaksKeyToOtherCaller(t *testing.T) {
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) { return rtShared, nil })
	h(t.Context(), "tools/call", rawCall("charge", "tenantA-secret-key", `{}`))
	unkeyed := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "charge", Arguments: json.RawMessage(`{}`)}}
	res, _ := h(t.Context(), "tools/call", unkeyed)
	if k := res.(*mcp.CallToolResult).Meta[MetaKey]; k != nil {
		t.Fatalf("key leaked: an unkeyed call by another caller received _meta.idempotency-key=%v (the handler's result was mutated)", k)
	}
}

func TestRT_SharedResultDataRace(t *testing.T) { // run with -race
	shared := &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "ok"}}}
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) { return shared, nil })
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			h(t.Context(), "tools/call", rawCall("charge", fmt.Sprint("k", i), `{}`))
		})
	}
	wg.Wait()
}

func TestRT_LapsedLeasesNeverSwept(t *testing.T) {
	s := NewMemoryStore()
	now := time.Now()
	s.setClock(func() time.Time { return now })
	for i := range 10000 {
		s.Acquire(t.Context(), fmt.Sprint("k", i), "fp", time.Second, time.Hour) // holder dies / Complete fails
	}
	now = now.Add(30 * 24 * time.Hour)
	s.Acquire(t.Context(), "trigger-sweep", "fp", time.Second, time.Hour)
	if n := s.Len(); n > 1 {
		t.Fatalf("%d dead-holder records still held 30 days later", n)
	}
}

func TestRT_StoredResultsUnbounded(t *testing.T) {
	big := strings.Repeat("x", 1<<20)
	store := NewMemoryStore()
	mw := Dedupe(store, DedupeOptions{Scope: SingleTenant})
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: big}}}, nil
	})
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := range 200 { // one client, 200 cheap calls with fresh keys
		h(t.Context(), "tools/call", rawCall("charge", fmt.Sprint("k", i), `{}`))
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	grew := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	runtime.KeepAlive(store)
	if grew > 100<<20 {
		t.Fatalf("200 keyed calls pinned %d MiB for 24h (no size cap, no entry cap, no per-caller quota)", grew>>20)
	}
}

// The key is the one from an OutcomeUnknownError.
func TestRT_RetryAfterTTLRunsAgain(t *testing.T) {
	t.Skip("accepted limit: a key is honoured for TTL; documented on DedupeOptions.TTL and in the README")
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
	now = now.Add(24*time.Hour + time.Second) // README: "call again later with unknown.Key"
	res, err := h(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
	if runs.Load() != 1 {
		t.Fatalf("same key 24h01s later ran again silently: status=%v err=%v", res.(*mcp.CallToolResult).Meta[MetaStatus], err)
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

type rtOut struct {
	Zeta  string  `json:"zeta"`
	ID    int64   `json:"id"`
	Alpha float64 `json:"alpha"`
}

func TestRT_ReplayFidelity(t *testing.T) {
	srv := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "t"}, nil)
	srv.AddTool(&mcp.Tool{Name: "charge", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return &mcp.CallToolResult{
				Meta: mcp.Meta{"ledgerSeq": int64(9007199254740993), "html": "<b>&</b>"},
				Content: []mcp.Content{
					&mcp.TextContent{Text: "a<b> ", Annotations: &mcp.Annotations{Priority: 1}},
					&mcp.ImageContent{Data: []byte{0, 1, 2, 255}, MIMEType: "image/png"},
					&mcp.ResourceLink{URI: "file:///r", Name: "r"},
					&mcp.EmbeddedResource{Resource: &mcp.ResourceContents{URI: "file:///e", Blob: []byte{9}}},
				},
				StructuredContent: rtOut{Zeta: "z", ID: 9007199254740993, Alpha: 1.0},
			}, nil
		})
	srv.AddReceivingMiddleware(Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant}))
	// capture raw result JSON as the client receives it
	var raw []string
	capture := func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			if method == "tools/call" && err == nil {
				r := *res.(*mcp.CallToolResult)
				m := mcp.Meta{}
				for k, v := range r.Meta {
					if k != MetaStatus {
						m[k] = v
					}
				}
				r.Meta = m
				b, _ := json.Marshal(&r)
				raw = append(raw, string(b))
			}
			return res, err
		}
	}
	cs := rtPair(t, srv, capture)
	p := &mcp.CallToolParams{Name: "charge", Arguments: map[string]any{}, Meta: mcp.Meta{MetaKey: "k"}}
	if _, err := cs.CallTool(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if _, err := cs.CallTool(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if raw[0] != raw[1] {
		t.Fatalf("replay differs from the original:\n first:  %s\n replay: %s", raw[0], raw[1])
	}
}

func TestRT_CancelWedgesKeyEvenWhenHandlerDidNothing(t *testing.T) {
	var acted atomic.Int64
	srv := mcp.NewServer(&mcp.Implementation{Name: "s", Version: "t"}, nil)
	srv.AddTool(&mcp.Tool{Name: "charge", InputSchema: json.RawMessage(`{"type":"object"}`)},
		func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			select { // waiting in a queue for a connection; nothing has happened yet
			case <-ctx.Done():
				return &mcp.CallToolResult{IsError: true, Meta: mcp.Meta{"retryable": true},
					Content: []mcp.Content{&mcp.TextContent{Text: "cancelled before any work"}}}, nil
			case <-time.After(60 * time.Millisecond):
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
	patient := rtPair(t, srv)
	res, err := patient.CallTool(t.Context(), &mcp.CallToolParams{Name: "charge", Arguments: map[string]any{},
		Meta: mcp.Meta{MetaKey: u.Key}})
	if err != nil || res.IsError || acted.Load() != 1 {
		t.Fatalf("key wedged: retry with it: res %+v err %v acted %d", res, err, acted.Load())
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

// v0 ignored a malformed key instead of rejecting it.
func TestRT_NonStringKeyBypassesDedupe(t *testing.T) {
	var runs atomic.Int64
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		runs.Add(1)
		return &mcp.CallToolResult{}, nil
	})
	for range 2 {
		req := rawCall("charge", "", `{}`)
		req.Params.Meta[MetaKey] = float64(12345) // a client that sends a numeric key
		if _, err := h(t.Context(), "tools/call", req); err != nil {
			return // rejected: fine
		}
	}
	if runs.Load() != 1 {
		t.Fatalf("a keyed call with a non-string key ran %d times with no error", runs.Load())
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

func TestRT_CompleteAfterLapseDropsResult(t *testing.T) {
	s := NewMemoryStore()
	now := time.Now()
	s.setClock(func() time.Time { return now })
	rec, _ := s.Acquire(t.Context(), "k", "fp", time.Second, time.Hour)
	now = now.Add(time.Second) // exactly at the boundary, no contender
	err := s.Complete(t.Context(), "k", rec.Token, []byte(`{}`), time.Hour)
	if err != nil {
		t.Fatalf("uncontended holder refused at lease boundary: %v", err)
	}
}

func TestRT_ReplayWireBytesDiffer(t *testing.T) {
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant})
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		return &mcp.CallToolResult{
			Meta:              mcp.Meta{"ledgerSeq": int64(9007199254740993)},
			Content:           []mcp.Content{&mcp.TextContent{Text: "ok"}},
			StructuredContent: rtOut{Zeta: "z", ID: 9007199254740993, Alpha: 1.0},
		}, nil
	})
	send := func() string {
		res, err := h(t.Context(), "tools/call", rawCall("charge", "k", `{}`))
		if err != nil {
			t.Fatal(err)
		}
		r := res.(*mcp.CallToolResult)
		delete(r.Meta, MetaStatus)
		b, _ := json.Marshal(r)
		return string(b)
	}
	first, replay := send(), send()
	if first != replay {
		t.Fatalf("replay differs from the original on the wire:\n first:  %s\n replay: %s", first, replay)
	}
}
