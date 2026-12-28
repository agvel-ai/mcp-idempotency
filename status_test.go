package idempotency

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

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
			if err := ResolveOutcome(ctx, s, "single-tenant", key, res); !errors.Is(err, want) {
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
