package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type fmEntry struct {
	res     *mcp.CallToolResult
	expires time.Time
}

// finemcpServer models the Caching middleware, middleware/cache.go at
// f0db81ca, best configuration: WithCacheOnlyTools("charge") and a
// CacheKeyFunc returning the tenant.
//   - key = tool:keyFunc:sha256(raw input bytes) (buildKey ~L241-257)
//   - hit -> cached copy; miss -> singleflight on the key, double-checked;
//     a handler error is not cached; TTL 5 min; in-memory LRU of 1024
//   - no idempotency key, no in-flight record outside the process
func finemcpServer(env *serverEnv) mcp.Middleware {
	var mu sync.Mutex
	cache := map[string]fmEntry{}
	var order []string
	ttl := scaled(5 * time.Minute)
	type flight struct {
		done chan struct{}
		res  mcp.Result
		err  error
	}
	flights := map[string]*flight{}
	get := func(k string) *mcp.CallToolResult {
		e, ok := cache[k]
		if !ok || time.Now().After(e.expires) {
			return nil
		}
		return cloneResult(e.res)
	}
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			r, ok := toolCall(method, req)
			if !ok {
				return next(ctx, method, req)
			}
			sum := sha256.Sum256(r.Params.Arguments)
			k := r.Params.Name + ":" + tenantOf(r) + ":" + hex.EncodeToString(sum[:])
			mu.Lock()
			if c := get(k); c != nil {
				mu.Unlock()
				return c, nil
			}
			if f := flights[k]; f != nil {
				mu.Unlock()
				<-f.done
				if c, ok := f.res.(*mcp.CallToolResult); ok && f.err == nil {
					return cloneResult(c), nil
				}
				return f.res, f.err
			}
			f := &flight{done: make(chan struct{})}
			flights[k] = f
			mu.Unlock()
			f.res, f.err = next(ctx, method, req)
			mu.Lock()
			delete(flights, k)
			switch {
			case crashed(r):
				if !env.sc.durable {
					cache = map[string]fmEntry{}
					order = nil
				}
			case threw(ctx, f.res, f.err):
			default:
				if len(order) >= 1024 {
					delete(cache, order[0])
					order = order[1:]
				}
				cache[k] = fmEntry{res: cloneResult(f.res.(*mcp.CallToolResult)), expires: time.Now().Add(ttl)}
				order = append(order, k)
			}
			mu.Unlock()
			close(f.done)
			return f.res, f.err
		}
	}
}
