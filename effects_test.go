package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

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

func textResult(s string) *mcp.CallToolResult {
	return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: s}}}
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

func only(e Effect) map[string]Effect { return map[string]Effect{"charge": e} }

func TestTransactionalTool(t *testing.T) {
	const key = "k"
	newDirect := func(t *testing.T, end func() (mcp.Result, error)) (*direct, *fakeTxStore) {
		s := newFakeTxStore()
		d := &direct{t: t, store: s, opts: DedupeOptions{Effects: only(Transactional)}}
		d.tool = func(ctx context.Context) (mcp.Result, error) {
			if TxFromContext(ctx) == nil {
				t.Error("no transaction")
			}
			s.write(storeKey("single-tenant", KeyFromContext(ctx)))
			return end()
		}
		return d, s
	}
	check := func(t *testing.T, d *direct, s *fakeTxStore, runs int64, effects int) {
		t.Helper()
		if d.runs.Load() != runs || s.committed() != effects {
			t.Fatalf("%d runs and %d effects, want %d and %d", d.runs.Load(), s.committed(), runs, effects)
		}
	}

	t.Run("success", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return textResult("ok"), nil })
		res, err := d.call(key)
		wantStatus(t, res, err, StatusExecuted)
		res, err = d.call(key)
		wantStatus(t, res, err, StatusReplayed)
		check(t, d, s, 1, 1)
		_, err = d.call(key, `{"other":1}`)
		wantCode(t, err, CodeKeyConflict)
	})
	t.Run("without a key", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return textResult("ok"), nil })
		for range 2 {
			res, err := d.call("")
			wantStatus(t, res, err, StatusExecuted)
		}
		check(t, d, s, 2, 2)
	})
	t.Run("error result is kept, its writes are not", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return &mcp.CallToolResult{IsError: true}, nil })
		res, err := d.call(key)
		wantStatus(t, res, err, StatusExecuted)
		res, err = d.call(key)
		wantStatus(t, res, err, StatusReplayed)
		check(t, d, s, 1, 0)
	})
	t.Run("retryable result", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) {
			return &mcp.CallToolResult{IsError: true, Meta: mcp.Meta{"retryable": true}}, nil
		})
		d.call(key)
		d.call(key)
		check(t, d, s, 2, 0)
	})
	t.Run("error", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return nil, errors.New("no") })
		for range 2 {
			_, err := d.call(key)
			wantCode(t, err, CodeNotStarted)
		}
		check(t, d, s, 2, 0)
	})
	t.Run("panic", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { panic("boom") })
		func() {
			defer func() { recover() }()
			d.call(key)
		}()
		check(t, d, s, 1, 0)
		if len(s.open) != 0 {
			t.Fatal("the transaction is still open")
		}
	})
	t.Run("asks for input", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return &mcp.CallToolResult{RequestState: "s"}, nil })
		if res, err := d.call(key); err != nil || res.RequestState != "s" {
			t.Fatalf("%+v, %v", res, err)
		}
		check(t, d, s, 1, 0)
	})
	t.Run("not a tool result", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return &mcp.ListToolsResult{}, nil })
		_, err := d.call(key)
		wantCode(t, err, jsonrpc.CodeInternalError)
		check(t, d, s, 1, 0)
	})
	t.Run("large result", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return textResult(strings.Repeat("x", 100)), nil })
		d.opts.MaxResultBytes = 50
		res, err := d.call(key)
		wantStatus(t, res, err, StatusExecuted)
		_, err = d.call(key)
		wantCode(t, err, CodeResultNotKept)
		check(t, d, s, 1, 1)
	})
	t.Run("commit fails", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return textResult("ok"), nil })
		fail := true
		s.commitFails = func() (bool, error) { f := fail; fail = false; return !f, nil }
		_, err := d.call(key)
		wantCode(t, err, CodeNotStarted)
		res, err := d.call(key)
		wantStatus(t, res, err, StatusExecuted)
		check(t, d, s, 2, 1)
	})
	t.Run("answer to the commit is lost", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return textResult("ok"), nil })
		s.commitFails = func() (bool, error) { return true, errors.New("connection lost") }
		_, err := d.call(key)
		wantCode(t, err, CodeInProgress)
		res, err := d.call(key)
		wantStatus(t, res, err, StatusReplayed)
		check(t, d, s, 1, 1)
	})
	t.Run("runs out of time", func(t *testing.T) {
		d, s := newDirect(t, nil)
		d.opts.Lease = 40 * time.Millisecond
		d.tool = func(ctx context.Context) (mcp.Result, error) {
			s.write(storeKey("single-tenant", key))
			<-ctx.Done()
			return &mcp.CallToolResult{IsError: true}, nil // as AddTool does
		}
		_, err := d.call(key)
		wantCode(t, err, CodeNotStarted)
		check(t, d, s, 1, 0)
	})
	t.Run("needs a TxStore", func(t *testing.T) {
		defer func() {
			if recover() == nil {
				t.Fatal("Dedupe took a store without transactions")
			}
		}()
		Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant, Effects: only(Transactional)})
	})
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
				if err := ResolveOutcome(ctx, s, "single-tenant", "k", nil, 0); err != nil {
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

func expireHold(t *testing.T, s *MemoryStore, key string) {
	t.Helper()
	s.mu.Lock()
	token := s.records[key].token
	s.mu.Unlock()
	if err := s.Extend(t.Context(), key, token, 0); err != nil {
		t.Fatal(err)
	}
}

func TestKeyTime(t *testing.T) {
	before := time.Now().Truncate(time.Millisecond)
	key := NewKey()
	made, ok := KeyTime(key)
	if !ok || made.Before(before) || time.Since(made) > time.Minute || len(key) > MaxKeyLen {
		t.Fatalf("KeyTime(%q) = %v, %v", key, made, ok)
	}
	if NewKey() == key {
		t.Fatal("two keys are the same")
	}
	step := StepKey(key, "refund-1")
	if m, ok := KeyTime(step); !ok || !m.Equal(made) {
		t.Fatalf("KeyTime(%q) = %v, %v, want the run's %v", step, m, ok, made)
	}
	if step != StepKey(key, "refund-1") || step == StepKey(key, "refund-2") || step == StepKey(NewKey(), "refund-1") {
		t.Fatal("step keys are not stable or not distinct")
	}
	for _, k := range []string{"", "k", "mcpk_", StepKey("run", "step"), key[1:], key + "0", strings.Replace(key, "mcpk_0", "mcpk_g", 1), strings.Replace(key, "mcpk_0", "mcpk_-", 1)} {
		if m, ok := KeyTime(k); ok {
			t.Errorf("KeyTime(%q) = %v", k, m)
		}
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
	// Near the edge, clocks that differ must not make a call run twice: the
	// key is refused while a record made with it could still be there.
	shift = 24*time.Hour - 4*time.Minute
	_, err = d.call(NewKey())
	wantCode(t, err, CodeKeyExpired)
}

func TestRequireTimedKeys(t *testing.T) {
	s := NewMemoryStore()
	d := &direct{t: t, store: s, tool: func(context.Context) (mcp.Result, error) { return textResult("ok"), nil }}
	ahead := timedKey(time.Now().Add(time.Hour), strings.Repeat("0", 32))
	res, err := d.call(ahead)
	wantStatus(t, res, err, StatusExecuted) // tolerated by default
	d.opts.RequireTimedKeys = true
	for _, key := range []string{"k", StepKey("run", "1"), timedKey(time.Now().Add(time.Hour), strings.Repeat("1", 32))} {
		_, err := d.call(key)
		wantCode(t, err, jsonrpc.CodeInvalidParams)
	}
	res, err = d.call(StepKey(NewKey(), "1"))
	wantStatus(t, res, err, StatusExecuted)
	if d.runs.Load() != 2 {
		t.Fatalf("%d runs", d.runs.Load())
	}
}

func TestStatusTool(t *testing.T) {
	s := newFakeTxStore()
	who := "alice"
	scope := func(context.Context, *mcp.CallToolRequest) string { return who }
	tool, handler := StatusTool(s, scope)
	if tool.Name != StatusToolName || !tool.Annotations.ReadOnlyHint {
		t.Fatalf("%+v", tool)
	}
	ask := func(key string) CallStatus {
		t.Helper()
		args, _ := json.Marshal(map[string]string{"key": key})
		res, err := handler(t.Context(), &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: args}})
		if err != nil {
			t.Fatal(err)
		}
		return res.StructuredContent.(CallStatus)
	}
	d := &direct{t: t, store: s, opts: DedupeOptions{Scope: scope}}
	d.tool = func(ctx context.Context) (mcp.Result, error) {
		if st := ask(KeyFromContext(ctx)); st.Status != "in_progress" {
			t.Errorf("while running: %+v", st)
		}
		return &mcp.CallToolResult{Content: []mcp.Content{}, StructuredContent: json.RawMessage(`{"b":2,"a":1.0}`)}, nil
	}
	if st := ask("k"); st.Status != "not_found" {
		t.Fatalf("%+v", st)
	}
	if _, err := d.call("k"); err != nil {
		t.Fatal(err)
	}
	st := ask("k")
	canon := `{"content":[],"structuredContent":{"a":1,"b":2}}`
	sum := sha256.Sum256([]byte(canon))
	if st.Status != "completed" || st.Digest != hex.EncodeToString(sum[:]) {
		t.Fatalf("%+v; result %s", st, st.Result)
	}
	who = "bob"
	if st := ask("k"); st.Status != "not_found" {
		t.Fatalf("another caller sees %+v", st)
	}
	who = "alice"
	d.tool = func(context.Context) (mcp.Result, error) { return nil, errors.New("partway") }
	d.call("u")
	if st := ask("u"); st.Status != "unknown" {
		t.Fatalf("%+v", st)
	}
	d.tool = func(context.Context) (mcp.Result, error) { return &mcp.ListToolsResult{}, nil }
	d.call("n")
	if st := ask("n"); st.Status != "result_not_kept" {
		t.Fatalf("%+v", st)
	}
	d.opts.Effects = only(Transactional)
	d.tool = func(ctx context.Context) (mcp.Result, error) {
		if st := ask(KeyFromContext(ctx)); st.Status != "in_progress" {
			t.Errorf("in a transaction: %+v", st)
		}
		return textResult("ok"), nil
	}
	d.call("t")
	who = ""
	if _, err := handler(t.Context(), &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: json.RawMessage(`{"key":"k"}`)}}); err == nil {
		t.Fatal("a caller without a scope got an answer")
	}
}

func TestResolveOutcome(t *testing.T) {
	ctx := t.Context()
	for _, lapsed := range []bool{false, true} {
		s := NewMemoryStore()
		d := &direct{t: t, store: s}
		if lapsed { // with a Check, a call that fails partway leaves a lapsed hold
			d.opts.Check = func(context.Context, *mcp.CallToolRequest, CallInfo) (Verdict, error) { return Verdict{}, nil }
		}
		resolve := func(key string, res *mcp.CallToolResult, want error) {
			t.Helper()
			if err := ResolveOutcome(ctx, s, "single-tenant", key, res, 0); !errors.Is(err, want) {
				t.Fatalf("lapsed %v, %s: %v, want %v", lapsed, key, err, want)
			}
		}
		resolve("did", nil, ErrNotUnknown) // no record
		d.tool = func(ctx context.Context) (mcp.Result, error) {
			resolve(KeyFromContext(ctx), nil, ErrNotUnknown) // still running
			return nil, errors.New("partway")
		}
		d.call("did")
		d.call("did-not")
		resolve("did", textResult("it did"), nil)
		resolve("did-not", nil, nil)
		d.tool = func(context.Context) (mcp.Result, error) { return textResult("ok"), nil }
		res, err := d.call("did")
		wantStatus(t, res, err, StatusReplayed)
		resolve("did", nil, ErrNotUnknown) // known by now
		res, err = d.call("did-not")
		wantStatus(t, res, err, StatusExecuted)
		if d.runs.Load() != 3 {
			t.Fatalf("%d runs", d.runs.Load())
		}
	}
}
