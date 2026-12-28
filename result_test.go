package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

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

// A result too large to keep is returned once; a retry learns that it ran.
func TestOversizedResultNotKept(t *testing.T) {
	mw := Dedupe(NewMemoryStore(), DedupeOptions{Scope: SingleTenant, MaxResultBytes: 64})
	runs := 0
	h := mw(func(context.Context, string, mcp.Request) (mcp.Result, error) {
		runs++
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: strings.Repeat("x", 200)}}}, nil
	})
	req := rawCall("x", "k", `{}`)
	if res, err := h(t.Context(), "tools/call", req); err != nil || res.(*mcp.CallToolResult).Meta[MetaStatus] != StatusExecuted {
		t.Fatalf("first: %v %v", res, err)
	}
	_, err := h(t.Context(), "tools/call", req)
	if we, ok := errors.AsType[*jsonrpc.Error](err); !ok || we.Code != CodeResultNotKept || runs != 1 {
		t.Fatalf("retry: %v, runs %d", err, runs)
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
