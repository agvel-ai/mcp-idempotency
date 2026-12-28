package idempotency

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// CapabilityKey names what [Dedupe] adds to a server's experimental
// capabilities in its initialize result, and to the _meta of each tool it
// covers in tools/list. [Retry] trusts a tool to be deduplicated only when
// that tool's _meta says so.
const CapabilityKey = "idempotency"

// ErrLeaseLost is the cause set on a handler's context when the call's key
// was taken over by another call while the handler ran, or may have been
// because the store could not be reached for a whole lease. The handler should
// stop: whatever it does next may duplicate its successor's work. A handler
// that writes to a resource should pass [CallInfo.Fence] with the write, so
// the resource itself can refuse a stale holder.
var ErrLeaseLost = errors.New("idempotency: lease lost to another call")

// Effect says how a tool acts on the world, which decides what [Dedupe] can
// promise when a call vanishes: its process dies, or stalls past the lease. It
// also decides what a call that fails partway leaves behind. If you change a
// tool's effect, calls that vanished before are treated by the new one.
type Effect int

const (
	// OneShot tools act in a way nothing here can undo or repeat safely. A
	// vanished call is never run again: its outcome is unknown, unless
	// [DedupeOptions.Check] can find it out.
	OneShot Effect = iota
	// Repeatable tools are safe to run again with the same key, because they
	// pass [CallInfo.Key] or [CallInfo.Fence] to a backend that acts once
	// for it. A call that vanished or failed partway is run again, with
	// [CallInfo.TakenOver] set and a higher fence. If such a run says that it
	// did nothing, that settles nothing: the run before it may have acted.
	Repeatable
	// Transactional tools act only through [TxFromContext], in the store's
	// own database. Their writes and the record of the call commit together,
	// so the effect happens exactly once wherever a server dies. A call that
	// asks for more input keeps nothing it wrote. The store must be a
	// [TxStore].
	Transactional
)

// Verdict is what [DedupeOptions.Check] found out about a call.
type Verdict struct {
	Finding Finding
	// Result is the call's result, if it Happened, for this caller and for
	// replay. Nil if it cannot be told: callers then get [CodeResultNotKept].
	Result *mcp.CallToolResult
}

// Finding says whether a call took effect.
type Finding int

const (
	// Unsure leaves the outcome open. The next retry checks again.
	Unsure Finding = iota
	// Happened: the call took effect.
	Happened
	// DidNotHappen: the call did not take effect and no longer can. The tool
	// is run again. The first call's server may have stalled just before it
	// sent the request, or the request may still be on its way, so finding
	// nothing at the provider is not enough on its own: wait out the time
	// that can take, or answer Unsure.
	DidNotHappen
)

// SingleTenant is a [DedupeOptions.Scope] for a server whose callers all
// share one namespace of keys: a server with one user, or one whose callers
// trust each other. Any caller can then replay any other caller's result by
// sending its key.
func SingleTenant(context.Context, *mcp.CallToolRequest) string { return "single-tenant" }

// DedupeOptions configures [Dedupe].
type DedupeOptions struct {
	// Scope returns the namespace of a call's key, such as the tenant or
	// the subject of the caller's access token, so that callers cannot
	// collide with or read each other's results. It is required: use
	// [SingleTenant] to share one namespace on purpose. A call whose scope
	// is empty is refused.
	Scope func(ctx context.Context, req *mcp.CallToolRequest) string
	// Covers reports which tools are deduplicated. Only those are marked
	// in tools/list, so clients retry only those after a lost response.
	// Default: every tool.
	Covers func(tool string) bool
	// RequireKey reports covered tools that refuse a call without a key,
	// with an invalid-params error. Default: none.
	RequireKey func(tool string) bool
	// Effects says how each tool acts on the world. A tool that is not
	// listed is [OneShot].
	Effects map[string]Effect
	// Check, if set, finds out whether a [OneShot] call that vanished or
	// failed partway took effect, usually by asking the provider for the
	// call's key. It runs when a retry arrives. Until it is sure, callers
	// get [CodeInProgress], so that they ask again. An error counts as
	// Unsure.
	Check func(ctx context.Context, req *mcp.CallToolRequest, info CallInfo) (Verdict, error)
	// RequireTimedKeys refuses a key that does not say when it was made (see
	// [KeyTime]), or that comes from a clock running ahead of the store's by
	// more than 5 minutes, or a quarter of MaxKeyAge if that is less. Without it,
	// a retry with such a key that arrives after TTL runs the call again.
	RequireTimedKeys bool
	// TTL is how long a call is remembered. A retry that comes later is
	// refused with [CodeKeyExpired] if its key says when it was made, and
	// runs the call again if not. Default 24h.
	//
	// If you raise it for a store in use, set MaxKeyAge to the old TTL, and
	// take that away once the new TTL has passed since the last server with
	// the old one stopped. Calls that server took are forgotten by the old TTL.
	TTL time.Duration
	// MaxKeyAge is how old a key without a record may be, if it says when it
	// was made. Default, and at most, TTL.
	MaxKeyAge time.Duration
	// Lease is how long a holder may go without renewing before another
	// call may take its key over. The middleware renews it while the
	// handler runs, so it lapses only when the process dies or stalls.
	// Default 30s.
	Lease time.Duration
	// InFlightWait is how long a duplicate waits for the call holding its
	// key before it gets a [CodeInProgress] error. Default 5s.
	InFlightWait time.Duration
	// MaxResultBytes bounds a result kept for replay. A larger result is
	// still returned, but a retry gets [CodeResultNotKept] instead of a
	// copy. Default 1 MiB.
	MaxResultBytes int
	// Cache reports whether a result is kept for replay. A result that is
	// not kept releases the key, so a retry runs the tool again. Default:
	// keep every result except an error that sets _meta "retryable": true,
	// which is how a tool says it did nothing and may be called again. An
	// ordinary error result is kept, because the tool may have acted
	// before it failed. Input-required results are never kept. A
	// Transactional call that succeeded is remembered either way: a retry
	// gets [CodeResultNotKept].
	Cache func(res *mcp.CallToolResult) bool
	// OnEvent, if set, is called for every keyed call with what happened.
	OnEvent func(DedupeEvent)
}

// DedupeEvent reports what [Dedupe] did with a keyed call.
type DedupeEvent struct {
	Tool string
	Key  string
	// Outcome is one of "executed", "replayed", "in-progress", "conflict",
	// "released", "unknown" (the call was interrupted after it may have
	// acted), "taken-over" (a vanished holder's key was taken),
	// "checked-happened" and "checked-did-not-happen" (what Check found),
	// "lease-lost", "not-kept", "expired", "rolled-back" (a Transactional
	// call left nothing behind), "not-started" (the store failed before the
	// call ran) or "unrecorded" (the call ran but the store could not be
	// told how it ended).
	Outcome string
}

func (o *DedupeOptions) defaults() {
	if o.TTL <= 0 {
		o.TTL = 24 * time.Hour
	}
	if o.MaxKeyAge <= 0 || o.MaxKeyAge > o.TTL {
		o.MaxKeyAge = o.TTL
	}
	if o.Lease <= 0 {
		o.Lease = 30 * time.Second
	}
	if o.InFlightWait <= 0 {
		o.InFlightWait = 5 * time.Second
	}
	if o.MaxResultBytes <= 0 {
		o.MaxResultBytes = 1 << 20
	}
	if o.Covers == nil {
		o.Covers = func(string) bool { return true }
	}
	if o.RequireKey == nil {
		o.RequireKey = func(string) bool { return false }
	}
	if o.Cache == nil {
		o.Cache = func(r *mcp.CallToolResult) bool {
			retryable, _ := r.Meta["retryable"].(bool)
			return !(r.IsError && retryable)
		}
	}
}

// Dedupe returns server receiving middleware that runs each keyed
// tools/call at most once per key while its record lives, and tells clients
// so: it adds the [CapabilityKey] capability to the initialize result and
// marks each covered tool in tools/list. Install it with
// [mcp.Server.AddReceivingMiddleware]. Every replica of a server must share
// one store.
//
// An error result is kept and replayed like any other. That includes an error
// from a handler added with [mcp.AddTool], which the SDK turns into an error
// result unless it is a bare [*jsonrpc.Error]. An error that does reach Dedupe
// (a bare one, or any error of a [mcp.ToolHandler]) is answered as
// [CodeOutcomeUnknown], because it does not say whether the tool acted first.
// The exception is a bare [*jsonrpc.Error] with the code for invalid params or
// method not found: it means the call was refused, and releases the key, so a
// handler must not return one after it has acted.
//
// Dedupe panics if store or opts.Scope is nil, or if a tool is Transactional and
// store is not a [TxStore].
func Dedupe(store Store, opts DedupeOptions) mcp.Middleware {
	if store == nil {
		panic("idempotency: Dedupe needs a Store")
	}
	if opts.Scope == nil {
		panic("idempotency: DedupeOptions.Scope is required; use SingleTenant to share one namespace")
	}
	opts.defaults()
	if _, ok := store.(TxStore); !ok {
		for tool, effect := range opts.Effects {
			if effect == Transactional {
				panic(fmt.Sprintf("idempotency: tool %q is Transactional, which needs a TxStore", tool))
			}
		}
	}
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "initialize", "server/discover":
				// Older clients learn capabilities from initialize, newer
				// ones from server/discover.
				res, err := next(ctx, method, req)
				if err != nil {
					return res, err
				}
				switch r := res.(type) {
				case *mcp.InitializeResult:
					c := *r
					c.Capabilities = advertise(r.Capabilities, opts.TTL)
					return &c, nil
				case *mcp.DiscoverResult:
					c := *r
					c.Capabilities = advertise(r.Capabilities, opts.TTL)
					return &c, nil
				}
				return res, nil
			case "tools/list":
				res, err := next(ctx, method, req)
				if lt, ok := res.(*mcp.ListToolsResult); ok && err == nil {
					return markTools(lt, opts.Covers), nil
				}
				return res, err
			case "tools/call":
				c, err := newCall(ctx, &opts, store, req)
				if err != nil {
					return nil, err
				}
				if c != nil {
					c.next, c.method = next, method
					return c.serve(ctx)
				}
			}
			return next(ctx, method, req)
		}
	}
}

// newCall returns nil if the call is none of Dedupe's business, and an error if
// it must not run.
func newCall(ctx context.Context, opts *DedupeOptions, store Store, req mcp.Request) (*call, error) {
	ctr, ok := req.(*mcp.CallToolRequest)
	if !ok || ctr.Params == nil || !opts.Covers(ctr.Params.Name) {
		return nil, nil
	}
	effect := opts.Effects[ctr.Params.Name]
	raw, present := ctr.Params.Meta[MetaKey]
	if !present {
		if opts.RequireKey(ctr.Params.Name) {
			return nil, invalidParams("tool %q requires %s in _meta", ctr.Params.Name, MetaKey)
		}
		if effect != Transactional {
			return nil, nil
		}
		raw = NewKey() // the tool counts on a transaction
	}
	key, ok := raw.(string)
	switch {
	case !ok:
		return nil, invalidParams("%s must be a string", MetaKey)
	case key == "":
		return nil, invalidParams("%s is empty", MetaKey)
	case len(key) > MaxKeyLen:
		return nil, invalidParams("%s longer than %d bytes", MetaKey, MaxKeyLen)
	}
	if _, ok := KeyTime(key); opts.RequireTimedKeys && !ok {
		return nil, invalidParams("%s does not say when it was made; make it with NewKey, or StepKey from a run made with NewKey", MetaKey)
	}
	scope := opts.Scope(ctx, ctr)
	if scope == "" {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidRequest,
			Message: "idempotency: no scope for this caller; the call was not run"}
	}
	return &call{
		opts: opts, store: store,
		req: ctr, tool: ctr.Params.Name, effect: effect,
		key: key, rawKey: raw, storeKey: storeKey(scope, key),
	}, nil
}

func invalidParams(format string, args ...any) error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: fmt.Sprintf(format, args...)}
}

// advertise returns a copy of caps that announces Dedupe. The SDK may share
// caps between sessions, so nothing is changed in place.
func advertise(caps *mcp.ServerCapabilities, ttl time.Duration) *mcp.ServerCapabilities {
	out := mcp.ServerCapabilities{}
	if caps != nil {
		out = *caps
	}
	out.Experimental = with(out.Experimental, CapabilityKey, map[string]any{
		"metaKey":    MetaKey,
		"ttlSeconds": int64(ttl / time.Second),
	})
	return &out
}

// markTools returns a copy of lt in which every covered tool's _meta
// carries {"idempotency": {"dedupe": true}}.
func markTools(lt *mcp.ListToolsResult, covers func(string) bool) *mcp.ListToolsResult {
	out := *lt
	out.Tools = make([]*mcp.Tool, len(lt.Tools))
	for i, t := range lt.Tools {
		if t == nil || !covers(t.Name) {
			out.Tools[i] = t
			continue
		}
		c := *t
		c.Meta = with(t.Meta, CapabilityKey, map[string]any{"dedupe": true})
		out.Tools[i] = &c
	}
	return &out
}

// with returns a copy of m, which may be nil, in which key has value.
func with[M ~map[string]any](m M, key string, value any) M {
	out := make(M, len(m)+1)
	maps.Copy(out, m)
	out[key] = value
	return out
}

// storeKey is what a store knows a key by. The scope's length keeps a scope
// and key from running into each other.
func storeKey(scope, key string) string {
	return strconv.Itoa(len(scope)) + ":" + scope + "|" + key
}

// call is one keyed tools/call on its way through [Dedupe].
type call struct {
	opts   *DedupeOptions
	store  Store
	next   mcp.MethodHandler
	method string
	req    *mcp.CallToolRequest
	tool   string
	effect Effect
	key    string // as the client sent it
	rawKey any    // the same
	// storeKey is key within its scope.
	storeKey string
	fp       string
	deadline time.Time // when a duplicate stops waiting
	rec      Record    // what the store last said about the key
}

// takeReq returns the request for the tool, which is the last to need it. If c
// kept it, a slow tool would keep all of it in memory.
func (c *call) takeReq() *mcp.CallToolRequest {
	req := c.req
	c.req = nil
	return req
}

func (c *call) event(outcome string) {
	if c.opts.OnEvent != nil {
		c.opts.OnEvent(DedupeEvent{Tool: c.tool, Key: c.key, Outcome: outcome})
	}
}

func (c *call) serve(ctx context.Context) (mcp.Result, error) {
	var err error
	if c.fp, err = callFingerprint(c.req.Params); err != nil {
		return nil, invalidParams("%v", err)
	}
	c.deadline = time.Now().Add(c.opts.InFlightWait)
	if c.effect == Transactional {
		return c.serveTx(ctx)
	}
	for {
		began := time.Now()
		var err error
		rec := &c.rec
		if *rec, err = c.store.Acquire(ctx, c.storeKey, c.fp, c.opts.Lease, c.opts.TTL); err != nil {
			return nil, c.unavailable(err)
		}
		if rec.State == Acquired {
			if err := c.misdated(rec); err != nil {
				// If this fails, the hold lapses, which is as good.
				c.persist(ctx, func(ctx context.Context) error { return c.store.Release(ctx, c.storeKey, rec.Token) })
				return nil, err
			}
			return c.run(ctx, rec, began)
		}
		if res, err, answered := c.answer(ctx, rec); answered {
			return res, err
		}
	}
}

// answer answers a duplicate from what the store says about its key, or waits
// for the call that holds it and reports false.
func (c *call) answer(ctx context.Context, rec *Record) (res mcp.Result, err error, answered bool) {
	if !fingerprintMatches(rec.Fingerprint, c.fp) {
		c.event("conflict")
		return nil, &jsonrpc.Error{Code: CodeKeyConflict,
			Message: fmt.Sprintf("%s %q was already used with a different tool or arguments", MetaKey, c.key)}, true
	}
	switch rec.State {
	case Done:
		switch {
		case isUnknown(rec.Result):
			c.event("unknown")
			return nil, c.unknown("was interrupted"), true
		case bytes.Equal(rec.Result, resultNotKept):
			c.event("not-kept")
			return nil, c.notKept(), true
		}
		stored, err := decodeResult(rec.Result)
		if err != nil {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "stored result: " + err.Error()}, true
		}
		c.event(StatusReplayed)
		return c.withStatus(stored, StatusReplayed), nil, true
	case InFlight:
		wait := time.Until(c.deadline)
		if wait <= 0 {
			return nil, c.inProgress("another call with this key is still running"), true
		}
		if err := c.waitFor(ctx, wait); err != nil {
			return nil, err, true
		}
		return nil, nil, false
	case Lapsed:
		// This starts an input-required flow over, one of whose later rounds
		// vanished. Take that round over.
		c.fp = rec.Fingerprint
		return nil, nil, false
	}
	return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "store returned an invalid state"}, true
}

// The errors of a keyed call.

func (c *call) unavailable(err error) error {
	return c.notStarted("idempotency store unavailable, the call was not run: " + err.Error())
}

func (c *call) notStarted(why string) error {
	c.event("not-started")
	return withRetryAfter(CodeNotStarted, c.opts.InFlightWait, why)
}

func (c *call) inProgress(why string) error {
	c.event("in-progress")
	return withRetryAfter(CodeInProgress, c.opts.InFlightWait, why)
}

func (c *call) unknown(what string) error {
	return &jsonrpc.Error{Code: CodeOutcomeUnknown,
		Message: fmt.Sprintf("the call with %s %q %s; whether it took effect is unknown", MetaKey, c.key, what)}
}

// unsettled is unknown, unless a retry can find out more.
func (c *call) unsettled(what string) error {
	if !c.runsOnce() {
		return c.inProgress(fmt.Sprintf("the call with %s %q %s; call again with the same key to learn the outcome", MetaKey, c.key, what))
	}
	return c.unknown(what)
}

func (c *call) notKept() error {
	return &jsonrpc.Error{Code: CodeResultNotKept,
		Message: fmt.Sprintf("the call with %s %q ran, but its result was not kept", MetaKey, c.key)}
}

// misdated returns an error if a key that was just acquired may have been used
// before without the store remembering it.
//
// A record is kept for at least MaxKeyAge after its key was made. The key's own
// time may be off by the skew between the clocks of its maker and the store, so a
// record is sure to exist only until MaxKeyAge less the skew. Both times here are
// thus taken from those two clocks; the server's own does not matter.
func (c *call) misdated(rec *Record) error {
	made, ok := KeyTime(c.key)
	if !ok || rec.TakenOver {
		return nil
	}
	skew := min(5*time.Minute, c.opts.MaxKeyAge/4)
	switch age := rec.Now.Sub(made); {
	case age > c.opts.MaxKeyAge-skew:
		c.event("expired")
		return &jsonrpc.Error{Code: CodeKeyExpired,
			Message: fmt.Sprintf("%s %q is older than this server remembers; whether an earlier call with it ran is unknown, and this one was not run", MetaKey, c.key)}
	case age < -skew && c.opts.RequireTimedKeys:
		return invalidParams("%s was made in the future, the call was not run; check the client's clock", MetaKey)
	}
	return nil
}

// waitFor blocks until the key leaves flight, wait passes or ctx ends.
func (c *call) waitFor(ctx context.Context, wait time.Duration) error {
	poll := 25 * time.Millisecond
	var ch <-chan struct{}
	if w, ok := c.store.(Waiter); ok {
		ch = w.Wait(c.storeKey)
		if ch == nil {
			return nil
		}
		// A dead holder never closes ch; look again once its lease could
		// have lapsed.
		poll = c.opts.Lease
	}
	t := time.NewTimer(min(poll, wait))
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
	case <-t.C:
	}
	return nil
}

// Markers stored in place of a result. Neither is JSON, so no result can
// collide with them.
var (
	unknownPrefix = []byte("idempotency: outcome unknown, fence ")
	resultNotKept = []byte("idempotency: result not kept")
)

// unknownOutcome says that nobody knows what the call that held the key under
// fence did. The fence lets that call, and no other, still put it right.
func unknownOutcome(fence uint64) []byte {
	return strconv.AppendUint(bytes.Clone(unknownPrefix), fence, 10)
}

func isUnknown(stored []byte) bool { return bytes.HasPrefix(stored, unknownPrefix) }

// storeCtx bounds a store call that must outlive the request's context.
func (c *call) storeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), c.opts.Lease)
}

// runsOnce reports whether nothing but this call can ever run the tool under
// its key, even after another call takes the key over.
func (c *call) runsOnce() bool { return c.effect == OneShot && c.opts.Check == nil }

// renewal keeps a lease alive until stop is called, so that a slow handler is not
// mistaken for a dead one. If the key is taken over anyway (the process stalled
// past the lease), or may have been (the store cannot be reached), it cancels the
// handler, unless a call that takes the key will not run the tool.
//
// A call that ends before its lease needs renewing costs a timer and no goroutine.
type renewal struct {
	c      *call
	ctx    context.Context
	token  string
	held   time.Time // the lease was last renewed then or later
	period time.Duration
	cancel context.CancelCauseFunc // of the handler

	mu      sync.Mutex
	timer   *time.Timer
	stopped bool
	busy    chan struct{} // closed when the latest renewal is over
}

func (r *renewal) start() {
	r.period = max(r.c.opts.Lease/3, time.Millisecond)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.timer = time.AfterFunc(r.period, r.renew)
}

// stop waits for a renewal under way.
func (r *renewal) stop() {
	r.mu.Lock()
	r.stopped = true
	r.timer.Stop()
	busy := r.busy
	r.mu.Unlock()
	if busy != nil {
		<-busy
	}
}

func (r *renewal) renew() {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	over := make(chan struct{})
	defer close(over)
	r.busy = over
	r.mu.Unlock()

	c, began := r.c, time.Now()
	// Give up on the store no later than the lease ends.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.ctx), max(c.opts.Lease-elapsed(r.held), r.period))
	err := c.store.Extend(ctx, c.storeKey, r.token, c.opts.Lease)
	cancel()
	lost := errors.Is(err, ErrNotHolder)
	if err == nil {
		r.held = began
	}
	if !c.runsOnce() && (lost || elapsed(r.held) >= c.opts.Lease) {
		r.cancel(ErrLeaseLost)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !lost && !r.stopped {
		r.timer.Reset(max(r.period-time.Since(began), 0))
	}
}

// elapsed is the time since t, by whichever of the two clocks says more: the
// monotonic one stands still while the machine sleeps.
func elapsed(t time.Time) time.Duration {
	now := time.Now()
	return max(now.Sub(t), now.Round(0).Sub(t.Round(0)))
}

// run runs the tool, or settles the call that vanished before it, while
// holding the key under rec, which was acquired at began or later.
func (c *call) run(ctx context.Context, rec *Record, began time.Time) (mcp.Result, error) {
	info := CallInfo{Key: c.key, TakenOver: rec.TakenOver, Fence: rec.Fence}
	hctx, cancelHandler := context.WithCancelCause(context.WithValue(ctx, infoCtx, info))
	defer cancelHandler(nil)
	lease := renewal{c: c, ctx: ctx, token: rec.Token, held: began, cancel: cancelHandler}
	lease.start()
	stopRenewing := lease.stop
	finished := false
	defer func() {
		stopRenewing()
		if !finished {
			// The handler panicked, maybe after acting. Record that the
			// outcome is unknown, then let the panic go on.
			c.interrupted(ctx, rec)
		}
	}()

	// A stall since the key was acquired, or while checking on an earlier
	// call, may have cost this call its key.
	renew := elapsed(began) > c.opts.Lease/2
	if rec.TakenOver {
		c.event("taken-over")
		if c.effect == OneShot {
			res, err, settled := c.settleVanished(hctx, rec, info, stopRenewing)
			if settled {
				finished = true
				return res, err
			}
			renew = true
		}
	}
	if err := c.ready(ctx, rec, renew, stopRenewing); err != nil {
		finished = true
		return nil, err
	}

	res, err := c.next(hctx, c.method, c.takeReq())
	finished = true
	stopRenewing()
	return c.conclude(ctx, rec, res, err, hctx.Err() != nil)
}

// conclude records what became of the tool's run and answers the call. It is
// apart from run so that a tool at work does not hold on to its stack.
func (c *call) conclude(ctx context.Context, rec *Record, res mcp.Result, err error, cancelled bool) (mcp.Result, error) {
	const lost = "lost its lease to another call while running"
	ctr, _ := res.(*mcp.CallToolResult)
	switch {
	case rec.TakenOver && c.effect == Repeatable && (refused(err) || err == nil && ctr != nil && ctr.IsError && !c.opts.Cache(ctr)):
		// This run did nothing, but the one before it may have acted.
		if c.interrupted(ctx, rec) == errLost {
			return nil, c.unsettled(lost)
		}
		return nil, c.unsettled("vanished once, and running it again did not settle it: " + errString(err, ctr))
	case ctr != nil && err == nil && !asksForInput(ctr) && !c.opts.Cache(ctr):
		// The tool says it did nothing and may be called again, whether
		// or not the caller is still waiting.
		switch c.release(ctx, rec) {
		case errLost:
			return nil, c.unsettled(lost)
		case errUnrecorded:
			return c.withStatus(ctr, StatusUnrecorded), nil
		}
		return c.withStatus(ctr, StatusReleased), nil
	case cancelled && (err != nil || ctr == nil || ctr.IsError),
		err != nil && !refused(err):
		// Cancelled mid-run, or failed in a way that says nothing about
		// whether it acted. The caller must not read the error as "it did
		// not happen".
		if c.interrupted(ctx, rec) == errLost {
			return nil, c.unsettled(lost)
		}
		return nil, c.unsettled("failed partway: " + errString(err, ctr))
	case err == nil && ctr == nil:
		// Another kind of result, such as a task handle: the call was
		// accepted and may be running. It cannot be replayed, but a retry
		// must not start it again.
		if c.finish(ctx, rec, resultNotKept, "not-kept") == errLost {
			return nil, c.unsettled(lost)
		}
		return res, nil
	case err != nil || asksForInput(ctr):
		// The call was refused before it ran, or asks for more input. The
		// next round of input is another call to the store, so the key has
		// to be free for it, even if an earlier try at that round vanished.
		switch c.release(ctx, rec) {
		case errLost:
			return nil, c.unsettled(lost)
		case errUnrecorded:
			if err == nil {
				// The answer to its question would be refused as a conflict.
				return nil, c.unknown("asked for input, but the store could not free its key")
			}
		}
		return res, err
	}
	data, outcome := c.encode(ctr, rec.Fence)
	switch c.finish(ctx, rec, data, outcome) {
	case errLost:
		return nil, c.unsettled(lost)
	case errUnrecorded:
		return c.withStatus(ctr, StatusUnrecorded), nil
	}
	return c.withStatus(ctr, StatusExecuted), nil
}

// ready is the last look before the tool runs. It returns an error if the
// caller is gone, and, if asked to renew the lease, if the key is no longer held.
func (c *call) ready(ctx context.Context, rec *Record, renew bool, stopRenewing func()) error {
	if ctx.Err() != nil {
		stopRenewing()
		if rec.TakenOver {
			c.persist(ctx, func(ctx context.Context) error { return c.store.Extend(ctx, c.storeKey, rec.Token, 0) })
			return c.inProgress("the caller gave up before it was clear what an earlier call with this key did")
		}
		c.release(ctx, rec)
		return c.notStarted("the caller gave up before the call ran")
	}
	if !renew {
		return nil
	}
	err := c.persist(ctx, func(ctx context.Context) error {
		return c.store.Extend(ctx, c.storeKey, rec.Token, c.opts.Lease)
	})
	if err == nil {
		return nil
	}
	stopRenewing()
	const why = "could not hold on to the key until the call ran: "
	if !rec.TakenOver && c.release(ctx, rec) == nil {
		return c.notStarted(why + err.Error())
	}
	return c.inProgress(why + err.Error())
}

// encode returns what to store for a result, and the event that reports it.
func (c *call) encode(res *mcp.CallToolResult, fence uint64) (data []byte, outcome string) {
	data, err := json.Marshal(res)
	switch {
	case err != nil:
		return unknownOutcome(fence), "unknown"
	case len(data) > c.opts.MaxResultBytes:
		return resultNotKept, "not-kept"
	}
	return data, StatusExecuted
}

// settleVanished deals with a key taken over from a OneShot call that
// vanished. It reports false if that call certainly did nothing, so that this
// one has to run the tool.
func (c *call) settleVanished(ctx context.Context, rec *Record, info CallInfo, stopRenewing func()) (res mcp.Result, err error, settled bool) {
	if c.opts.Check == nil {
		stopRenewing()
		c.finish(ctx, rec, unknownOutcome(rec.Vanished), "unknown")
		return nil, c.unknown("was interrupted before it finished"), true
	}
	v, err := c.opts.Check(ctx, c.req, info)
	switch {
	case err == nil && v.Finding == DidNotHappen:
		c.event("checked-did-not-happen")
		return nil, nil, false
	case err == nil && v.Finding == Happened:
		stopRenewing()
		c.event("checked-happened")
		data := resultNotKept
		if v.Result != nil {
			data, _ = c.encode(v.Result, rec.Fence)
		}
		// The call happened, whether or not the store can be told.
		c.complete(ctx, rec.Token, data)
		if v.Result == nil {
			return nil, c.notKept(), true
		}
		return c.withStatus(v.Result, StatusReplayed), nil, true
	}
	stopRenewing()
	c.interrupted(ctx, rec)
	what := "was interrupted, and it is not clear yet whether it took effect"
	if err != nil {
		what += ": " + err.Error()
	}
	return nil, c.unsettled(what), true
}

// refused reports whether err says the call was turned down before its tool
// ran, as the SDK answers for an unknown tool. The error must be bare: one
// wrapped in another, or with any other code, may come from a server the tool
// called after it acted.
func refused(err error) bool {
	we, ok := err.(*jsonrpc.Error)
	return ok && (we.Code == jsonrpc.CodeInvalidParams || we.Code == jsonrpc.CodeMethodNotFound)
}

func errString(err error, r *mcp.CallToolResult) string {
	if err != nil {
		return err.Error()
	}
	if r != nil {
		for _, c := range r.Content {
			if t, ok := c.(*mcp.TextContent); ok {
				return t.Text
			}
		}
	}
	return "cancelled"
}

// release forgets the key and reports the event, with the errors of finish.
func (c *call) release(ctx context.Context, rec *Record) error {
	failed := false
	err := c.persist(ctx, func(ctx context.Context) error {
		err := c.store.Release(ctx, c.storeKey, rec.Token)
		if failed && errors.Is(err, ErrNotHolder) {
			// Maybe the first try worked, and only the answer was lost.
			if r, lErr := c.store.Lookup(ctx, c.storeKey); lErr == nil && r.State == Free {
				return nil
			}
		}
		failed = err != nil
		return err
	})
	if errors.Is(err, ErrNotHolder) && c.runsOnce() {
		err = c.putRight(ctx, rec, nil)
	}
	return c.settle("released", err)
}

var (
	errLost       = errors.New("lost")
	errUnrecorded = errors.New("unrecorded")
)

// interrupted records that this call may or may not have acted. If a retry can
// check or run it again, it ends the lease instead, so that the next one takes
// the key over.
func (c *call) interrupted(ctx context.Context, rec *Record) error {
	if !c.runsOnce() {
		return c.settle("unknown", c.persist(ctx, func(ctx context.Context) error {
			return c.store.Extend(ctx, c.storeKey, rec.Token, 0)
		}))
	}
	return c.finish(ctx, rec, unknownOutcome(rec.Fence), "unknown")
}

// complete stores data under the key.
func (c *call) complete(ctx context.Context, token string, data []byte) error {
	return c.persist(ctx, func(ctx context.Context) error {
		return c.store.Complete(ctx, c.storeKey, token, data, c.opts.TTL)
	})
}

// persist runs a write to the store, retrying briefly if it fails.
func (c *call) persist(ctx context.Context, write func(context.Context) error) error {
	for i := 0; ; i++ {
		sctx, cancel := c.storeCtx(ctx)
		err := write(sctx)
		cancel()
		if err == nil || errors.Is(err, ErrNotHolder) || i == 2 {
			return err
		}
		time.Sleep(10 * time.Millisecond << i)
	}
}

// finish completes the key and reports the event. It returns errLost if
// another call took the key over, and errUnrecorded if the store failed.
func (c *call) finish(ctx context.Context, rec *Record, data []byte, outcome string) error {
	err := c.complete(ctx, rec.Token, data)
	if errors.Is(err, ErrNotHolder) && c.runsOnce() && !isUnknown(data) {
		err = c.putRight(ctx, rec, data)
	}
	return c.settle(outcome, err)
}

// putRight makes data the outcome of a call that stalled, if the retry that took
// its key recorded that its outcome is unknown. Now it is known. Nil data
// means that the call did nothing.
func (c *call) putRight(ctx context.Context, rec *Record, data []byte) error {
	return c.persist(ctx, func(ctx context.Context) error {
		now, err := c.store.Lookup(ctx, c.storeKey)
		switch {
		case err != nil:
			return err
		case now.State != Done || !bytes.Equal(now.Result, unknownOutcome(rec.Fence)):
			return ErrNotHolder
		}
		return c.store.Resolve(ctx, c.storeKey, now, data)
	})
}

func (c *call) settle(outcome string, err error) error {
	switch {
	case err == nil:
		c.event(outcome)
		return nil
	case errors.Is(err, ErrNotHolder):
		c.event("lease-lost")
		return errLost
	default:
		// The call ran, but the store does not say how it ended, so a
		// retry finds a key whose holder vanished. Say so on the result.
		c.event("unrecorded")
		return errUnrecorded
	}
}

func asksForInput(r *mcp.CallToolResult) bool {
	return r.InputRequests != nil || r.RequestState != ""
}

// withStatus returns a copy of r whose _meta carries the key and status. It
// never changes r, which the handler may still hold.
func (c *call) withStatus(r *mcp.CallToolResult, status any) *mcp.CallToolResult {
	out := *r
	out.Meta = make(mcp.Meta, len(r.Meta)+2)
	maps.Copy(out.Meta, r.Meta)
	out.Meta[MetaKey] = c.rawKey
	out.Meta[MetaStatus] = status
	return &out
}

// decodeResult restores a stored result. structuredContent is kept as the
// stored bytes and _meta numbers as json.Number, so a replay carries the
// same values as the first answer.
func decodeResult(b []byte) (*mcp.CallToolResult, error) {
	var r mcp.CallToolResult
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, err
	}
	if !bytes.Contains(b, []byte(`"_meta"`)) && !bytes.Contains(b, []byte(`"structuredContent"`)) {
		return &r, nil
	}
	var raw struct {
		Meta json.RawMessage `json:"_meta"`
		SC   json.RawMessage `json:"structuredContent"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, err
	}
	if len(raw.SC) > 0 {
		r.StructuredContent = raw.SC
	}
	if len(raw.Meta) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw.Meta))
		dec.UseNumber()
		var m mcp.Meta
		if err := dec.Decode(&m); err != nil {
			return nil, err
		}
		r.Meta = m
	}
	return &r, nil
}

// retryHint is the data of a [CodeNotStarted] or [CodeInProgress] error.
type retryHint struct {
	RetryAfterMs int64 `json:"retryAfterMs"`
}

func withRetryAfter(code int64, retryAfter time.Duration, msg string) error {
	data, _ := json.Marshal(retryHint{retryAfter.Milliseconds()})
	return &jsonrpc.Error{Code: code, Message: msg, Data: data}
}

// retryAfter reads the retryAfterMs hint from an error.
func retryAfter(e *jsonrpc.Error) time.Duration {
	var hint retryHint
	if len(e.Data) == 0 || json.Unmarshal(e.Data, &hint) != nil || hint.RetryAfterMs < 0 {
		return 0
	}
	return time.Duration(hint.RetryAfterMs) * time.Millisecond
}
