package main

// Server-side models of each rival's dedupe policy, as receiving middleware
// around the same tool handler. Each model cites the source it mirrors.
// Common crash rule: when the attempt carries metaCrash, the process "dies"
// after the handler's effect: the model does no bookkeeping (no complete,
// release or renewal) and, unless the scenario keeps a durable store (or
// the rival's only store is durable), its in-process state is lost.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/sqlitestore"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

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

// ---------------------------------------------------------- mcp-idempotency

// crashStore wraps a store so a crashed holder's writes vanish (a dead
// process cannot renew or complete). restart returns the store the next
// process finds: an empty one, the same one, or the same file opened again.
type crashStore struct {
	mu      sync.Mutex
	inner   idempotency.Store
	holder  map[string]string // storeKey -> current holder token
	dead    map[string]bool   // dead tokens
	restart func(idempotency.Store) idempotency.Store
}

func newCrashStore(inner idempotency.Store, restart func(idempotency.Store) idempotency.Store) *crashStore {
	return &crashStore{inner: inner, holder: map[string]string{}, dead: map[string]bool{}, restart: restart}
}

func (s *crashStore) cur() idempotency.Store {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inner
}

func (s *crashStore) isDead(tok string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dead[tok]
}

func (s *crashStore) Acquire(ctx context.Context, key, fp string, lease, keep time.Duration) (idempotency.Record, error) {
	r, err := s.cur().Acquire(ctx, key, fp, lease, keep)
	if err == nil && r.State == idempotency.Acquired {
		s.mu.Lock()
		s.holder[key] = r.Token
		s.mu.Unlock()
	}
	return r, err
}

func (s *crashStore) Extend(ctx context.Context, key, tok string, lease time.Duration) error {
	if s.isDead(tok) {
		return nil
	}
	return s.cur().Extend(ctx, key, tok, lease)
}

func (s *crashStore) Complete(ctx context.Context, key, tok string, res []byte, ttl time.Duration) error {
	if s.isDead(tok) {
		return nil
	}
	return s.cur().Complete(ctx, key, tok, res, ttl)
}

func (s *crashStore) Release(ctx context.Context, key, tok string) error {
	if s.isDead(tok) {
		return nil
	}
	return s.cur().Release(ctx, key, tok)
}

func (s *crashStore) Lookup(ctx context.Context, key string) (idempotency.Record, error) {
	return s.cur().Lookup(ctx, key)
}

func (s *crashStore) Resolve(ctx context.Context, key string, old, res []byte, ttl time.Duration) error {
	return s.cur().Resolve(ctx, key, old, res, ttl)
}

func (s *crashStore) crash(storeKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.holder[storeKey]; ok {
		s.dead[t] = true
	}
	s.inner = s.restart(s.inner)
}

// memCrashStore is a crashStore around a MemoryStore, which can also wake
// waiting duplicates.
type memCrashStore struct{ *crashStore }

func (s memCrashStore) Wait(key string) <-chan struct{} {
	return s.cur().(*idempotency.MemoryStore).Wait(key)
}

// mcpretryServer is the library's own Dedupe with durations scaled 1:100.
// scoped keys by tenant; otherwise all callers share SingleTenant.
func mcpretryServer(scoped bool, effect idempotency.Effect) serverFactory {
	return func(env *serverEnv) mcp.Middleware {
		cs := newCrashStore(idempotency.NewMemoryStore(), func(old idempotency.Store) idempotency.Store {
			if env.sc.durable {
				return old
			}
			return idempotency.NewMemoryStore()
		})
		return dedupe(env, cs, memCrashStore{cs}, scoped, effect)
	}
}

// sqliteServer is Dedupe scoped by tenant on a real SQLite file, which each
// crash closes and opens again.
func sqliteServer(env *serverEnv) mcp.Middleware {
	dir, err := os.MkdirTemp("", "rivalbench")
	if err != nil {
		log.Fatal(err)
	}
	open := func() idempotency.Store {
		s, err := sqlitestore.Open(filepath.Join(dir, "keys.db"))
		if err != nil {
			log.Fatal(err)
		}
		return s
	}
	cs := newCrashStore(open(), func(old idempotency.Store) idempotency.Store {
		old.(*sqlitestore.Store).Close()
		return open()
	})
	env.onClose = func() {
		cs.cur().(*sqlitestore.Store).Close()
		os.RemoveAll(dir)
	}
	return dedupe(env, cs, cs, true, idempotency.OneShot)
}

// dedupe installs Dedupe on store, which is cs or a wrapper of it.
func dedupe(env *serverEnv, cs *crashStore, store idempotency.Store, scoped bool, effect idempotency.Effect) mcp.Middleware {
	opts := idempotency.DedupeOptions{Lease: scaled(30 * time.Second), InFlightWait: scaled(5 * time.Second),
		Scope: idempotency.SingleTenant, Effects: map[string]idempotency.Effect{"charge": effect}}
	if scoped {
		opts.Scope = func(_ context.Context, req *mcp.CallToolRequest) string { return tenantOf(req) }
	}
	env.onCrash = func(req *mcp.CallToolRequest) {
		k, _ := keyOf(req)
		s := "single-tenant"
		if scoped {
			s = tenantOf(req)
		}
		cs.crash(fmt.Sprintf("%d:%s|%s", len(s), s, k))
	}
	return idempotency.Dedupe(store, opts)
}

// ---------------------------------------------- ogdevhq/mcp-retry-safe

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
					left := time.Until(cp.leaseUntil)
					if left < scaled(time.Second) {
						left = scaled(time.Second)
					}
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

// ------------------------------------- tripl3tr3s/mcp-tool-idempotency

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

func mustCanon(args json.RawMessage) []byte {
	var v any
	if json.Unmarshal(args, &v) != nil {
		return args
	}
	b, _ := json.Marshal(v) // encoding/json sorts map keys
	return b
}

// ------------------------------------------- krish-shahh/mcp-idempotent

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

// --------------------------------------------- oscarbol09/mcp-redoubt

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

// ---------------------------------------------------- finemcp/finemcp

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
