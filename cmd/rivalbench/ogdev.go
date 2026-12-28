package main

import (
	"context"
	"maps"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ogdevMeta stands for META_KEY (src/meta.js); its value does not matter.
const ogdevMeta = "ogdev-retry-safe"

type ogRec struct {
	fp         string
	pending    bool
	owner      int64
	leaseUntil time.Time
	result     *mcp.CallToolResult
	expires    time.Time
}

// ogdevServer models retrySafe, src/retry-safe.ts and MemoryStore,
// src/store.ts, at cd779729:
//   - key from _meta idempotency-key / idempotencyKey; no key: run plainly
//   - stored key = canonicalJson([scope, key]); scope defaults to the OAuth
//     clientId (here: the tenant) (~L94-97)
//   - fingerprint = digest({tool, arguments}) in RFC 8785 form (~L128)
//   - claim: absent or completed-and-expired -> claimed; pending, lease
//     expired, same fingerprint -> claimed with takeover; else existing
//     (store.ts ~L88-109)
//   - existing: other fingerprint -> isError binding_mismatch; pending ->
//     isError in_progress, retryAfterMs = max(1000, lease left), returned at
//     once with no waiting; completed -> stored result, status replayed
//   - lease 30s renewed every lease/3 while the handler runs
//   - handler throws -> release, rethrow (~L149-152); isError result ->
//     released unless cacheErrors (set true here: the safer setting)
//   - no unknown-outcome state; retention 24h
func ogdevServer(env *serverEnv) mcp.Middleware {
	var mu sync.Mutex
	recs := map[string]*ogRec{}
	var owners int64
	lease := scaled(30 * time.Second)
	const retention = 24 * time.Hour
	status := func(r *mcp.CallToolResult, st string, extra map[string]any) *mcp.CallToolResult {
		m := map[string]any{"status": st}
		maps.Copy(m, extra)
		if r.Meta == nil {
			r.Meta = mcp.Meta{}
		}
		r.Meta[ogdevMeta] = m
		return r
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
			sk := tenantOf(r) + "\x00" + key
			fp := canonFP(r.Params.Name, r.Params.Arguments)
			now := time.Now()

			mu.Lock()
			rec := recs[sk]
			if rec != nil && !rec.pending && !now.Before(rec.expires) {
				delete(recs, sk)
				rec = nil
			}
			var me int64
			switch {
			case rec == nil:
				owners++
				me = owners
				recs[sk] = &ogRec{fp: fp, pending: true, owner: me, leaseUntil: now.Add(lease)}
			case rec.pending && !now.Before(rec.leaseUntil) && rec.fp == fp:
				owners++
				me = owners
				rec.owner, rec.leaseUntil = me, now.Add(lease)
			default:
				cp := *rec
				mu.Unlock()
				switch {
				case cp.fp != fp:
					return status(errResult("binding_mismatch: nothing was executed", false, nil), "binding_mismatch", nil), nil
				case cp.pending:
					left := max(time.Until(cp.leaseUntil), scaled(time.Second))
					return status(errResult("in_progress: nothing new was executed", true, nil), "in_progress",
						map[string]any{"retryAfterMs": float64(left) / float64(time.Millisecond)}), nil
				default:
					return status(cloneResult(cp.result), "replayed", nil), nil
				}
			}
			mu.Unlock()

			dead := false
			stop := renewer(lease/3, func() {
				mu.Lock()
				if x := recs[sk]; x != nil && x.pending && x.owner == me && !dead {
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
					recs = map[string]*ogRec{}
				}
				return res, err
			}
			x := recs[sk]
			mine := x != nil && x.pending && x.owner == me
			if threw(ctx, res, err) {
				if mine {
					delete(recs, sk) // release
				}
				return res, err
			}
			ctr := res.(*mcp.CallToolResult)
			if !mine {
				return status(ctr, "executed", map[string]any{"warning": "lease_lost"}), nil
			}
			recs[sk] = &ogRec{fp: fp, result: cloneResult(ctr), expires: time.Now().Add(retention)}
			return status(ctr, "executed", nil), nil
		}
	}
}
