package idempotency

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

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

func TestKeyTooLong(t *testing.T) {
	h := newHarness()
	cs := h.connect(t, setup{dedupe: true})
	_, err := keyed(t.Context(), cs, strings.Repeat("k", MaxKeyLen+1), chargeArgs("o1"))
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != jsonrpc.CodeInvalidParams {
		t.Fatalf("err = %v", err)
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

func TestRequireTimedKeys(t *testing.T) {
	s := NewMemoryStore()
	d := &direct{t: t, store: s, tool: func(context.Context) (mcp.Result, error) { return textResult("ok"), nil }}
	ahead := timedKey(time.Now().Add(time.Hour), [16]byte{})
	res, err := d.call(ahead)
	wantStatus(t, res, err, StatusExecuted) // tolerated by default
	d.opts.RequireTimedKeys = true
	for _, key := range []string{"k", StepKey("run", "1"), timedKey(time.Now().Add(time.Hour), [16]byte{1})} {
		_, err := d.call(key)
		wantCode(t, err, jsonrpc.CodeInvalidParams)
	}
	res, err = d.call(StepKey(NewKey(), "1"))
	wantStatus(t, res, err, StatusExecuted)
	if d.runs.Load() != 2 {
		t.Fatalf("%d runs", d.runs.Load())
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
