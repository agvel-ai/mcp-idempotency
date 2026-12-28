package idempotency

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestTransactionalTool(t *testing.T) {
	const key = "k"
	newDirect := func(t *testing.T, end func() (mcp.Result, error)) (*direct, *fakeTxStore) {
		s := newFakeTxStore()
		d := &direct{t: t, store: s, opts: DedupeOptions{Effects: only(Transactional)}}
		d.tool = func(ctx context.Context) (mcp.Result, error) {
			if TxFromContext(ctx) == nil {
				t.Error("no transaction")
			}
			s.write(storeKey("single-tenant", KeyFromContext(ctx)), "tool")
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
		for range 2 {
			res, err := d.call(key)
			wantStatus(t, res, err, StatusReleased)
		}
		check(t, d, s, 2, 0)
	})
	t.Run("commits by itself and fails", func(t *testing.T) {
		d, s := newDirect(t, nil)
		sk := storeKey("single-tenant", key)
		for _, end := range []func() (mcp.Result, error){
			func() (mcp.Result, error) { return nil, errors.New("no") },
			func() (mcp.Result, error) {
				return &mcp.CallToolResult{IsError: true, Meta: mcp.Meta{"retryable": true}}, nil
			},
			func() (mcp.Result, error) { return &mcp.CallToolResult{RequestState: "s"}, nil },
		} {
			s.MemoryStore.Resolve(t.Context(), sk, first(s.Lookup(t.Context(), sk)), nil)
			runs, effects := d.runs.Load(), s.committed()
			d.tool = func(ctx context.Context) (mcp.Result, error) {
				s.write(sk, "tool")
				s.commitItself(ctx, sk)
				return end()
			}
			for range 2 {
				_, err := d.call(key)
				wantCode(t, err, CodeOutcomeUnknown)
			}
			check(t, d, s, runs+1, effects+1)
		}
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
	t.Run("result not wanted", func(t *testing.T) {
		d, s := newDirect(t, func() (mcp.Result, error) { return textResult("ok"), nil })
		d.opts.Cache = func(*mcp.CallToolResult) bool { return false }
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
			s.write(storeKey("single-tenant", key), "tool")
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
