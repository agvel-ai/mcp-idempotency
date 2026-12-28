package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type krRec struct {
	status  string // pending, complete, failed
	result  *mcp.CallToolResult
	expires time.Time
}

// krishServer models IdempotentProxy, src/proxy.ts and src/key.ts at
// 17bb541c, as a proxy in front of the server:
//   - key: "explicit:"+_meta idempotency-key if it is a string (no scope,
//     no argument check), else runId:tool:sha256(sorted-key JSON of args),
//     runId once per proxy (proxy.ts ~L56-62, ~L92-95; key.ts ~L38-41)
//   - reserve atomically; already reserved: poll every 50ms up to 30s for a
//     non-pending entry, then JSON-RPC -32000 "timed out waiting"
//   - complete -> cached result; failed -> claim once more and forward
//   - upstream JSON-RPC error -> failed; any result, isError included ->
//     complete and cached (settleToolCall ~L127-132)
//   - notifications/cancelled is forwarded and changes nothing; the
//     upstream (TS SDK) sends no response for an aborted request, so the
//     key stays pending; TTL 10 min
func krishServer(env *serverEnv) mcp.Middleware {
	var mu sync.Mutex
	recs := map[string]*krRec{}
	runID := randomKey()
	ttl, wait, poll := scaled(10*time.Minute), scaled(30*time.Second), time.Millisecond
	reserve := func(k string) bool {
		mu.Lock()
		defer mu.Unlock()
		x := recs[k]
		if x == nil || time.Now().After(x.expires) || x.status == "failed" {
			recs[k] = &krRec{status: "pending", expires: time.Now().Add(ttl)}
			return true
		}
		return false
	}
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		forward := func(ctx context.Context, method string, req mcp.Request, r *mcp.CallToolRequest, k string) (mcp.Result, error) {
			res, err := next(ctx, method, req)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case crashed(r):
				if !env.sc.durable {
					recs = map[string]*krRec{}
				}
			case ctx.Err() != nil: // cancelled: no upstream response, stays pending
			case err != nil:
				recs[k] = &krRec{status: "failed", expires: time.Now().Add(ttl)}
			default:
				recs[k] = &krRec{status: "complete", result: cloneResult(res.(*mcp.CallToolResult)), expires: time.Now().Add(ttl)}
			}
			return res, err
		}
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			r, ok := toolCall(method, req)
			if !ok {
				return next(ctx, method, req)
			}
			var k string
			if ek, ok := r.Params.Meta[metaKey].(string); ok {
				k = "explicit:" + ek
			} else {
				sum := sha256.Sum256(mustCanon(r.Params.Arguments))
				k = runID + ":" + r.Params.Name + ":" + hex.EncodeToString(sum[:])
			}
			if reserve(k) {
				return forward(ctx, method, req, r, k)
			}
			deadline := time.Now().Add(wait)
			for {
				mu.Lock()
				x := recs[k]
				var st string
				var cached *mcp.CallToolResult
				if x != nil {
					st, cached = x.status, x.result
				}
				mu.Unlock()
				switch st {
				case "complete":
					return cloneResult(cached), nil
				case "failed", "":
					if reserve(k) {
						return forward(ctx, method, req, r, k)
					}
					return nil, &jsonrpc.Error{Code: -32000, Message: "could not be retried"}
				}
				if time.Now().After(deadline) {
					return nil, &jsonrpc.Error{Code: -32000, Message: "timed out waiting for the original to complete",
						Data: json.RawMessage(`{"` + metaUnknown + `":true}`)}
				}
				if err := sleep(ctx, poll); err != nil {
					return nil, err
				}
			}
		}
	}
}
