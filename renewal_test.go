package idempotency

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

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
	req := rawCall("x", "k", `{}`)
	_, err := h(t.Context(), "tools/call", req)
	if we, ok := errors.AsType[*jsonrpc.Error](err); !errors.Is(cause, ErrLeaseLost) || !ok || we.Code != CodeInProgress {
		t.Fatalf("cause %v, err %v", cause, err)
	}
}

type cannotExtend struct{ *MemoryStore }

func (cannotExtend) Extend(context.Context, string, string, time.Duration) error {
	return errors.New("store is down")
}

// A handler that another call could replace is stopped once its lease must have
// lapsed, even if the store cannot say so.
func TestStoreOutageCancelsHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &cannotExtend{NewMemoryStore()}
		d := &direct{t: t, store: s, opts: DedupeOptions{Effects: only(Repeatable), Lease: 30 * time.Second}}
		start := time.Now()
		d.tool = func(ctx context.Context) (mcp.Result, error) {
			<-ctx.Done()
			if d := time.Since(start); d < 20*time.Second || d > 40*time.Second || context.Cause(ctx) != ErrLeaseLost {
				t.Errorf("stopped after %v: %v", d, context.Cause(ctx))
			}
			return nil, ctx.Err()
		}
		_, err := d.call("k")
		wantCode(t, err, CodeInProgress)
	})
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
