package main

import (
	"context"
	"encoding/json"
	"maps"
	"sync"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// serverFactory builds a server-side model of one rival's dedupe policy, as
// receiving middleware around the same tool handler. Each model cites the
// source it mirrors. Common crash rule: when the attempt carries metaCrash,
// the process "dies" after the handler's effect: the model does no
// bookkeeping (no complete, release or renewal) and, unless the scenario
// keeps a durable store (or the rival's only store is durable), its
// in-process state is lost.
type serverFactory func(env *serverEnv) mcp.Middleware

func toolCall(method string, req mcp.Request) (*mcp.CallToolRequest, bool) {
	if method != "tools/call" {
		return nil, false
	}
	r, ok := req.(*mcp.CallToolRequest)
	return r, ok && r.Params != nil
}

func canonFP(tool string, args json.RawMessage) string {
	fp, err := idempotency.Fingerprint(tool, args) // RFC 8785 canonical JSON + SHA-256
	if err != nil {
		return "bad"
	}
	return fp
}

func cloneResult(r *mcp.CallToolResult) *mcp.CallToolResult {
	b, _ := json.Marshal(r)
	var c mcp.CallToolResult
	json.Unmarshal(b, &c)
	return &c
}

func errResult(msg string, unknown bool, meta mcp.Meta) *mcp.CallToolResult {
	r := &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: msg}}, Meta: mcp.Meta{}}
	maps.Copy(r.Meta, meta)
	if unknown {
		r.Meta[metaUnknown] = true
	}
	return r
}

// threw: the handler failed because the request was cancelled. In the
// TypeScript SDK an aborted handler throws; in go-sdk it surfaces as an
// error result with the context done.
func threw(ctx context.Context, res mcp.Result, err error) bool {
	if err != nil {
		return true
	}
	ctr, _ := res.(*mcp.CallToolResult)
	return ctx.Err() != nil && (ctr == nil || ctr.IsError)
}

// renewer calls f every period until stop is closed.
func renewer(period time.Duration, f func()) (stop func()) {
	ch := make(chan struct{})
	go func() {
		t := time.NewTicker(period)
		defer t.Stop()
		for {
			select {
			case <-ch:
				return
			case <-t.C:
				f()
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(ch) }) }
}

func mustCanon(args json.RawMessage) []byte {
	var v any
	if json.Unmarshal(args, &v) != nil {
		return args
	}
	b, _ := json.Marshal(v) // encoding/json sorts map keys
	return b
}
