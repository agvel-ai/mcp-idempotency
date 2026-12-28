package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type t3Rec struct {
	state      string // pending, completed, uncertain
	fp         string
	owner      int64
	leaseUntil time.Time
	result     *mcp.CallToolResult
}

type t3Flight struct {
	fp   string
	done chan struct{}
	res  mcp.Result
	err  error
}

// t3Server models IdempotencyStore.execute, src/store.ts at 8c6ccc49, wired
// into a tool handler by the server author (the library reads no _meta
// itself; here the key comes from _meta, namespaced by tenant as its README
// advises). Best configuration for safety: inFlightWaitMs 5s (default 0),
// onLeaseExpired 'uncertain' (default 'retry'), isRetryable false for an
// aborted executor (default: all errors retryable), verifyRequest true.
//   - layer 1: in-process in-flight map; a duplicate shares the promise,
//     conflict if its request fingerprint differs
//   - fingerprint = sha256(stableStringify(request)), tool name excluded
//   - claim: completed -> replay; uncertain -> IdempotencyUncertainError;
//     live lease -> poll every 100ms until inFlightWaitMs, then
//     IdempotencyInFlightError; expired lease -> marked uncertain
//   - executor throws: abort -> uncertain (uncertainTtl 30d); other ->
//     released; lease 60s renewed every lease/3; ttl 24h
//
// Thrown errors become isError results in the TypeScript SDK.
func t3Server(best bool) serverFactory {
	return func(env *serverEnv) mcp.Middleware { return t3Model(env, best) }
}

// t3Model: best=false keeps the library defaults: inFlightWaitMs 0,
// onLeaseExpired 'retry' (take over and run again), every error retryable
// (an aborted executor releases the key).
func t3Model(env *serverEnv, best bool) mcp.Middleware {
	var mu sync.Mutex
	recs := map[string]*t3Rec{}
	flights := map[string]*t3Flight{}
	var owners int64
	lease, wait, poll := scaled(60*time.Second), scaled(5*time.Second), scaled(100*time.Millisecond)
	if !best {
		wait = 0
	}

	runOnce := func(ctx context.Context, method string, req mcp.Request, r *mcp.CallToolRequest, next mcp.MethodHandler, sk, fp string) (mcp.Result, error) {
		deadline := time.Now().Add(wait)
		for {
			mu.Lock()
			rec := recs[sk]
			now := time.Now()
			if rec != nil && rec.fp != fp {
				mu.Unlock()
				return errResult("IdempotencyConflictError", false, nil), nil
			}
			switch {
			case rec == nil || (!best && rec.state == "pending" && !now.Before(rec.leaseUntil)):
				// absent, or (defaults) a crashed holder taken over: onLeaseExpired 'retry'
				owners++
				me := owners
				recs[sk] = &t3Rec{state: "pending", fp: fp, owner: me, leaseUntil: now.Add(lease)}
				mu.Unlock()
				dead := false
				stop := renewer(lease/3, func() {
					mu.Lock()
					if x := recs[sk]; x != nil && x.state == "pending" && x.owner == me && !dead {
						x.leaseUntil = time.Now().Add(lease)
					}
					mu.Unlock()
				})
				res, err := next(ctx, method, req)
				stop()
				mu.Lock()
				defer mu.Unlock()
				if crashed(r) {
					dead = true
					if !env.sc.durable {
						recs = map[string]*t3Rec{}
						flights = map[string]*t3Flight{}
					}
					return res, err
				}
				x := recs[sk]
				if x == nil || x.owner != me {
					return errResult("IdempotencyLeaseLostError", false, nil), nil
				}
				if threw(ctx, res, err) {
					if best && ctx.Err() != nil {
						x.state = "uncertain" // isRetryable(abort) == false
					} else {
						delete(recs, sk) // backend.fail: key free for a retry
					}
					return res, err
				}
				x.state, x.result = "completed", cloneResult(res.(*mcp.CallToolResult))
				return res, err
			case rec.state == "completed":
				out := cloneResult(rec.result)
				mu.Unlock()
				return out, nil
			case rec.state == "uncertain":
				mu.Unlock()
				return errResult("IdempotencyUncertainError", true, nil), nil
			case now.Before(rec.leaseUntil): // live holder
				mu.Unlock()
				if !time.Now().Before(deadline) {
					return errResult("IdempotencyInFlightError", true, nil), nil
				}
				if err := sleep(ctx, poll); err != nil {
					return nil, err
				}
			default: // crashed holder, onLeaseExpired: 'uncertain'
				rec.state = "uncertain"
				mu.Unlock()
				return errResult("IdempotencyUncertainError", true, nil), nil
			}
		}
	}

	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			r, ok := toolCall(method, req)
			if !ok {
				return next(ctx, method, req)
			}
			key, ok := keyOf(r)
			if !ok {
				return next(ctx, method, req)
			}
			sk := tenantOf(r) + ":" + key
			sum := sha256.Sum256(mustCanon(r.Params.Arguments))
			fp := "sha256:" + hex.EncodeToString(sum[:])
			mu.Lock()
			if f := flights[sk]; f != nil {
				mu.Unlock()
				if f.fp != fp {
					return errResult("IdempotencyConflictError", false, nil), nil
				}
				select {
				case <-f.done:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if c, ok := f.res.(*mcp.CallToolResult); ok && f.err == nil {
					return cloneResult(c), nil
				}
				return f.res, f.err
			}
			f := &t3Flight{fp: fp, done: make(chan struct{})}
			flights[sk] = f
			mu.Unlock()
			f.res, f.err = runOnce(ctx, method, req, r, next, sk, fp)
			mu.Lock()
			if flights[sk] == f {
				delete(flights, sk)
			}
			mu.Unlock()
			close(f.done)
			return f.res, f.err
		}
	}
}
