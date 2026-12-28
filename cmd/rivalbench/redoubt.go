package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type rdRec struct {
	inFlight bool
	result   *mcp.CallToolResult
	expires  time.Time
}

// redoubtServer models the idempotency breaker, internal/guard/guard.go
// (CallTool ~L189-222), internal/idempotency/idempotency.go (AcquireAt
// ~L111-136) and internal/store/store.go (~L221-273) at ce4d5ecf, in its
// best configuration: replay mode (default block), apply to mutations, a
// long TTL, bbolt on disk (survives a restart).
//   - key = session_id:tool:sha256(jcs(args)); no client key
//   - live record: completed -> replay; in flight -> ErrDuplicateCall at
//     once (no wait); absent or expired -> write in-flight, ExpiresAt=TTL
//   - upstream error (a cancelled call included) -> Release; success, any
//     result -> Complete (cached); a dead process leaves the in-flight
//     record until TTL
func redoubtServer(env *serverEnv) mcp.Middleware {
	var mu sync.Mutex
	recs := map[string]*rdRec{}
	const ttl = 24 * time.Hour
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			r, ok := toolCall(method, req)
			if !ok {
				return next(ctx, method, req)
			}
			sum := sha256.Sum256(mustCanon(r.Params.Arguments))
			k := fmt.Sprintf("%p:%s:%s", r.Session, r.Params.Name, hex.EncodeToString(sum[:]))
			mu.Lock()
			x := recs[k]
			if x != nil && time.Now().Before(x.expires) {
				mu.Unlock()
				if !x.inFlight && x.result != nil {
					return cloneResult(x.result), nil
				}
				return nil, &jsonrpc.Error{Code: -32000, Message: "duplicate call: suppressed repeated call"}
			}
			recs[k] = &rdRec{inFlight: true, expires: time.Now().Add(ttl)}
			mu.Unlock()
			res, err := next(ctx, method, req)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case crashed(r): // bbolt is a file: the in-flight record survives
			case err != nil || ctx.Err() != nil:
				delete(recs, k) // lease.Release()
			default:
				recs[k] = &rdRec{result: cloneResult(res.(*mcp.CallToolResult)), expires: time.Now().Add(ttl)}
			}
			return res, err
		}
	}
}
