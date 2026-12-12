package main

// Client-side strategies. Each is sending middleware placed outside the
// sends counter and the fault injector, so every attempt is counted and
// rolls its own fault.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func randomKey() string {
	var b [16]byte
	rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// noAnswer reports a failure where the server may have run the call: a
// transport error or an attempt timeout, as opposed to a JSON-RPC error.
func noAnswer(ctx context.Context, err error) bool {
	var we *jsonrpc.Error
	return err != nil && !errors.As(err, &we) && ctx.Err() == nil
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func attempt(ctx context.Context, sc scenario, next mcp.MethodHandler, method string, req mcp.Request) (mcp.Result, error) {
	if sc.attemptTO > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, sc.attemptTO)
		defer cancel()
	}
	return next(ctx, method, req)
}

// blindClient resends any call that got no answer, with no key: what an
// unmodified agent host, or a gateway such as mcp-resile with a retry policy
// on a write tool, does. Backoff is exponential with full jitter.
func blindClient(maxAttempts int, base, max time.Duration) func(scenario, uint64) mcp.Middleware {
	return func(sc scenario, seed uint64) mcp.Middleware {
		return func(next mcp.MethodHandler) mcp.MethodHandler {
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				if method != "tools/call" {
					return next(ctx, method, req)
				}
				ceil := base
				for n := 1; ; n++ {
					res, err := attempt(ctx, sc, next, method, req)
					if !noAnswer(ctx, err) || n >= maxAttempts {
						return res, err
					}
					sleep(ctx, jitter(ceil))
					if ceil *= 2; ceil > max {
						ceil = max
					}
				}
			}
		}
	}
}

func jitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	var b [8]byte
	rand.Read(b[:])
	u := uint64(0)
	for _, x := range b {
		u = u<<8 | uint64(x)
	}
	return time.Duration(u % uint64(d))
}

// keyedClient attaches a key (the caller's, or a random one per logical call)
// and resends a call that got no answer with the same key. It is the client
// tripl3tr3s/mcp-tool-idempotency leaves to the caller (it ships none); it
// gets the same attempt budget as the others.
func keyedClient(maxAttempts int) func(scenario, uint64) mcp.Middleware {
	return func(sc scenario, seed uint64) mcp.Middleware {
		inner := blindClient(maxAttempts, time.Millisecond, 5*time.Millisecond)(sc, seed)
		return func(next mcp.MethodHandler) mcp.MethodHandler {
			h := inner(next)
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				if method == "tools/call" {
					if p, _ := req.GetParams().(*mcp.CallToolParams); p != nil {
						if k, _ := p.Meta[metaKey].(string); k == "" {
							req = withMeta(req, metaKey, randomKey())
						}
					}
				}
				return h(ctx, method, req)
			}
		}
	}
}

// ogdevClient models callToolSafely, ogdevhq/mcp-retry-safe src/client.ts
// at cd779729: key in _meta["idempotency-key"] (random UUID if none); retry
// only SdkError RequestTimeout/ConnectionClosed/SendFailed/NotConnected and
// HTTP 429/5xx (isRetryable, ~L66-80); on a result whose _meta status is
// in_progress wait retryAfterMs ?? delay, capped at maxWaitMs (~L49-60);
// return every other result, isError included; delay starts at backoffMs
// (250ms) and doubles, no jitter; on exhaustion rethrow the last error, or
// return the last in_progress result (~L52-56). maxAttempts raised from 4 to
// the shared budget of 8.
func ogdevClient(maxAttempts int) func(scenario, uint64) mcp.Middleware {
	return func(sc scenario, seed uint64) mcp.Middleware {
		backoff, maxWait := scaled(250*time.Millisecond), scaled(30*time.Second)
		return func(next mcp.MethodHandler) mcp.MethodHandler {
			return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
				if method != "tools/call" {
					return next(ctx, method, req)
				}
				if p, _ := req.GetParams().(*mcp.CallToolParams); p != nil {
					if k, _ := p.Meta[metaKey].(string); k == "" {
						req = withMeta(req, metaKey, randomKey())
					}
				}
				delay := backoff
				for n := 1; ; n++ {
					res, err := attempt(ctx, sc, next, method, req)
					if err != nil {
						if !noAnswer(ctx, err) || n >= maxAttempts {
							return res, err
						}
						sleep(ctx, min(delay, maxWait))
						delay *= 2
						continue
					}
					ctr, _ := res.(*mcp.CallToolResult)
					op, _ := ctr.Meta[ogdevMeta].(map[string]any)
					if op == nil || op["status"] != "in_progress" || n >= maxAttempts {
						return res, err
					}
					wait := delay
					if ms, ok := op["retryAfterMs"].(float64); ok {
						wait = time.Duration(ms * float64(time.Millisecond))
					}
					sleep(ctx, min(wait, maxWait))
					delay *= 2
				}
			}
		}
	}
}

// mcpretryClient is the library's own Retry, configured as in faultbench.
func mcpretryClient(maxAttempts int) func(scenario, uint64) mcp.Middleware {
	return func(sc scenario, seed uint64) mcp.Middleware {
		return idempotency.Retry(idempotency.RetryOptions{MaxAttempts: maxAttempts, BaseDelay: time.Millisecond,
			MaxDelay: 5 * time.Millisecond, AttemptTimeout: sc.attemptTO, Seed: seed})
	}
}
