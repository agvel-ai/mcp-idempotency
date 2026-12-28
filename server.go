package idempotency

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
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
// was taken over by another call while the handler ran. The handler should
// stop: whatever it does next may duplicate its successor's work. A handler
// that writes to a resource should pass [CallInfo.Fence] with the write, so
// the resource itself can refuse a stale holder.
var ErrLeaseLost = errors.New("idempotency: lease lost to another call")

// TakeoverPolicy says what [Dedupe] does when a retry finds that the call
// holding its key vanished (its process died or stalled past the lease).
type TakeoverPolicy int

const (
	// TakeoverUnknown records the key's outcome as unknown and answers
	// [CodeOutcomeUnknown]. The vanished call may have acted, and nothing
	// in this library can know, so it never runs the call a second time.
	TakeoverUnknown TakeoverPolicy = iota
	// TakeoverRerun runs the call again, with [CallInfo.TakenOver] set and
	// a higher [CallInfo.Fence]. Use it only for handlers that check
	// whether their effect already happened, or that write through a
	// downstream key or fence of their own.
	TakeoverRerun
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
	// Takeover says what happens when the call holding a key vanished.
	// Default [TakeoverUnknown].
	Takeover TakeoverPolicy
	// TTL is how long a result is kept for replay. A retry that comes
	// later runs the call again. Default 24h.
	TTL time.Duration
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
	// before it failed. Input-required results are never kept.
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
	// acted), "taken-over" (a vanished holder's key was taken; with
	// TakeoverUnknown the outcome is then recorded as unknown),
	// "lease-lost", "not-kept", "not-started" (the store failed before the
	// call ran) or "unrecorded" (the call ran but the store could not be
	// told how it ended).
	Outcome string
}

func (o *DedupeOptions) defaults() {
	if o.TTL <= 0 {
		o.TTL = 24 * time.Hour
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
// Dedupe panics if store or opts.Scope is nil.
func Dedupe(store Store, opts DedupeOptions) mcp.Middleware {
	if store == nil {
		panic("idempotency: Dedupe needs a Store")
	}
	if opts.Scope == nil {
		panic("idempotency: DedupeOptions.Scope is required; use SingleTenant to share one namespace")
	}
	opts.defaults()
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "initialize", "server/discover":
				// Older clients learn capabilities from initialize, newer
				// ones from server/discover.
				res, err := next(ctx, method, req)
				switch r := res.(type) {
				case *mcp.InitializeResult:
					if err == nil {
						c := *r
						c.Capabilities = advertise(r.Capabilities, opts.TTL)
						return &c, nil
					}
				case *mcp.DiscoverResult:
					if err == nil {
						c := *r
						c.Capabilities = advertise(r.Capabilities, opts.TTL)
						return &c, nil
					}
				}
				return res, err
			case "tools/list":
				res, err := next(ctx, method, req)
				if lt, ok := res.(*mcp.ListToolsResult); ok && err == nil {
					return markTools(lt, opts.Covers), nil
				}
				return res, err
			case "tools/call":
			default:
				return next(ctx, method, req)
			}
			ctr, ok := req.(*mcp.CallToolRequest)
			if !ok || ctr.Params == nil || !opts.Covers(ctr.Params.Name) {
				return next(ctx, method, req)
			}
			raw, present := ctr.Params.Meta[MetaKey]
			if !present {
				if opts.RequireKey(ctr.Params.Name) {
					return nil, invalidParams("tool %q requires %s in _meta", ctr.Params.Name, MetaKey)
				}
				return next(ctx, method, req)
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
			scope := opts.Scope(ctx, ctr)
			if scope == "" {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidRequest,
					Message: "idempotency: no scope for this caller; the call was not run"}
			}
			d := deduper{opts: opts, store: store, next: next}
			return d.serve(ctx, method, ctr, key, fmt.Sprintf("%d:%s|%s", len(scope), scope, key))
		}
	}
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
	out.Experimental = maps.Clone(out.Experimental)
	if out.Experimental == nil {
		out.Experimental = map[string]any{}
	}
	out.Experimental[CapabilityKey] = map[string]any{
		"metaKey":    MetaKey,
		"ttlSeconds": int64(ttl / time.Second),
	}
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
		c.Meta = maps.Clone(t.Meta)
		if c.Meta == nil {
			c.Meta = mcp.Meta{}
		}
		c.Meta[CapabilityKey] = map[string]any{"dedupe": true}
		out.Tools[i] = &c
	}
	return &out
}

type deduper struct {
	opts  DedupeOptions
	store Store
	next  mcp.MethodHandler
}

func (d *deduper) event(tool, key, outcome string) {
	if d.opts.OnEvent != nil {
		d.opts.OnEvent(DedupeEvent{Tool: tool, Key: key, Outcome: outcome})
	}
}

func (d *deduper) serve(ctx context.Context, method string, req *mcp.CallToolRequest, key, storeKey string) (mcp.Result, error) {
	tool := req.Params.Name
	fp, err := callFingerprint(req.Params)
	if err != nil {
		return nil, invalidParams("%v", err)
	}
	deadline := time.Now().Add(d.opts.InFlightWait)
	for {
		rec, err := d.store.Acquire(ctx, storeKey, fp, d.opts.Lease)
		if err != nil {
			// Nothing ran. The caller may retry with the same key.
			d.event(tool, key, "not-started")
			return nil, withRetryAfter(CodeNotStarted, d.opts.InFlightWait,
				"idempotency store unavailable, the call was not run: "+err.Error())
		}
		if !fingerprintMatches(rec.Fingerprint, fp) {
			d.event(tool, key, "conflict")
			return nil, &jsonrpc.Error{Code: CodeKeyConflict,
				Message: fmt.Sprintf("%s %q was already used with a different tool or arguments", MetaKey, key)}
		}
		switch rec.State {
		case Done:
			switch {
			case bytes.Equal(rec.Result, unknownOutcome):
				d.event(tool, key, "unknown")
				return nil, outcomeUnknown(key, "was interrupted")
			case bytes.Equal(rec.Result, resultNotKept):
				d.event(tool, key, "not-kept")
				return nil, &jsonrpc.Error{Code: CodeResultNotKept,
					Message: fmt.Sprintf("the call with %s %q ran, but its result was too large to keep", MetaKey, key)}
			}
			res, err := decodeResult(rec.Result)
			if err != nil {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "stored result: " + err.Error()}
			}
			d.event(tool, key, StatusReplayed)
			return withStatus(res, key, StatusReplayed), nil
		case Acquired:
			if rec.TakenOver {
				d.event(tool, key, "taken-over")
				if d.opts.Takeover == TakeoverUnknown {
					if d.complete(ctx, storeKey, rec.Token, unknownOutcome) != nil {
						d.event(tool, key, "unrecorded")
					}
					return nil, outcomeUnknown(key, "was interrupted before it finished")
				}
			}
			return d.run(ctx, method, req, storeKey, key, rec)
		case InFlight:
			wait := time.Until(deadline)
			if wait <= 0 {
				d.event(tool, key, "in-progress")
				return nil, withRetryAfter(CodeInProgress, d.opts.InFlightWait, "another call with this key is still running")
			}
			if err := d.waitFor(ctx, storeKey, wait); err != nil {
				return nil, err
			}
		default:
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "store returned an invalid state"}
		}
	}
}

func outcomeUnknown(key, what string) error {
	return &jsonrpc.Error{Code: CodeOutcomeUnknown,
		Message: fmt.Sprintf("the call with %s %q %s; whether it took effect is unknown", MetaKey, key, what)}
}

// waitFor blocks until key leaves flight, wait passes or ctx ends.
func (d *deduper) waitFor(ctx context.Context, key string, wait time.Duration) error {
	poll := 25 * time.Millisecond
	var ch <-chan struct{}
	if w, ok := d.store.(Waiter); ok {
		ch = w.Wait(key)
		if ch == nil {
			return nil
		}
		// A dead holder never closes ch; look again once its lease could
		// have lapsed.
		poll = d.opts.Lease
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
	unknownOutcome = []byte("idempotency: outcome unknown")
	resultNotKept  = []byte("idempotency: result not kept")
)

// storeCtx bounds a store call that must outlive the request's context.
func (d *deduper) storeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), d.opts.Lease)
}

func (d *deduper) run(ctx context.Context, method string, req *mcp.CallToolRequest, storeKey, key string, rec Record) (res mcp.Result, err error) {
	tool := req.Params.Name
	hctx, cancelHandler := context.WithCancelCause(context.WithValue(ctx, infoCtx,
		CallInfo{Key: key, TakenOver: rec.TakenOver, Fence: rec.Fence}))
	defer cancelHandler(nil)

	// Keep the lease alive while the handler runs, so a slow handler is
	// not mistaken for a dead one. If the key is taken over anyway (the
	// process stalled past the lease), stop the handler.
	stop := make(chan struct{})
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		t := time.NewTicker(max(d.opts.Lease/3, time.Millisecond))
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				sctx, cancel := d.storeCtx(ctx)
				err := d.store.Extend(sctx, storeKey, rec.Token, d.opts.Lease)
				cancel()
				if errors.Is(err, ErrNotHolder) {
					cancelHandler(ErrLeaseLost)
					return
				}
			}
		}
	}()
	stopRenewing := sync.OnceFunc(func() { close(stop); <-renewed })
	finished := false
	defer func() {
		stopRenewing()
		if !finished {
			// The handler panicked, maybe after acting. Record that the
			// outcome is unknown, then let the panic go on.
			d.finish(ctx, tool, storeKey, key, rec.Token, unknownOutcome, "unknown")
		}
	}()

	res, err = d.next(hctx, method, req)
	finished = true
	stopRenewing()

	if errors.Is(context.Cause(hctx), ErrLeaseLost) {
		// Another call holds the key now and may run the tool too.
		d.event(tool, key, "lease-lost")
		return nil, outcomeUnknown(key, "lost its lease to another call while running")
	}

	ctr, _ := res.(*mcp.CallToolResult)
	cancelled := ctx.Err() != nil
	switch {
	case ctr != nil && err == nil && !asksForInput(ctr) && !d.opts.Cache(ctr):
		// The tool says it did nothing and may be called again, whether
		// or not the caller is still waiting.
		if d.release(ctx, tool, storeKey, key, rec.Token) == errUnrecorded {
			return withStatus(ctr, key, StatusUnrecorded), nil
		}
		return withStatus(ctr, key, StatusExecuted), nil
	case cancelled && (err != nil || ctr == nil || ctr.IsError),
		err != nil && !refused(err):
		// Cancelled mid-run, or failed in a way that says nothing about
		// whether it acted. A retry must not run it again, and the caller
		// must not read the error as "it did not happen".
		if d.finish(ctx, tool, storeKey, key, rec.Token, unknownOutcome, "unknown") == errLost {
			return nil, outcomeUnknown(key, "lost its lease to another call while running")
		}
		return nil, outcomeUnknown(key, "failed partway: "+errString(err, ctr))
	case err == nil && ctr == nil:
		// Another kind of result, such as a task handle: the call was
		// accepted and may be running. It cannot be replayed, but a retry
		// must not start it again.
		if d.finish(ctx, tool, storeKey, key, rec.Token, resultNotKept, "not-kept") == errLost {
			return nil, outcomeUnknown(key, "lost its lease to another call while running")
		}
		return res, nil
	case err != nil || asksForInput(ctr):
		// The call was refused before it ran, or asks for more input.
		if d.release(ctx, tool, storeKey, key, rec.Token) == errUnrecorded && err == nil {
			// The answer to its question would be refused as a conflict.
			return nil, outcomeUnknown(key, "asked for input, but the store could not free its key")
		}
		return res, err
	}
	enc, mErr := json.Marshal(ctr)
	data, outcome := enc, StatusExecuted
	switch {
	case mErr != nil:
		data, outcome = unknownOutcome, "unknown"
	case len(enc) > d.opts.MaxResultBytes:
		data, outcome = resultNotKept, "not-kept"
	}
	switch d.finish(ctx, tool, storeKey, key, rec.Token, data, outcome) {
	case errLost:
		return nil, outcomeUnknown(key, "lost its lease to another call while running")
	case errUnrecorded:
		return withStatus(ctr, key, StatusUnrecorded), nil
	}
	return withStatus(ctr, key, StatusExecuted), nil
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
func (d *deduper) release(ctx context.Context, tool, storeKey, key, token string) error {
	return d.settle(tool, key, "released", d.persist(ctx, func(ctx context.Context) error {
		return d.store.Release(ctx, storeKey, token)
	}))
}

var (
	errLost       = errors.New("lost")
	errUnrecorded = errors.New("unrecorded")
)

// complete stores data under the key.
func (d *deduper) complete(ctx context.Context, storeKey, token string, data []byte) error {
	return d.persist(ctx, func(ctx context.Context) error {
		return d.store.Complete(ctx, storeKey, token, data, d.opts.TTL)
	})
}

// persist runs a write to the store, retrying briefly if it fails.
func (d *deduper) persist(ctx context.Context, write func(context.Context) error) error {
	for i := 0; ; i++ {
		sctx, cancel := d.storeCtx(ctx)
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
func (d *deduper) finish(ctx context.Context, tool, storeKey, key, token string, data []byte, outcome string) error {
	return d.settle(tool, key, outcome, d.complete(ctx, storeKey, token, data))
}

func (d *deduper) settle(tool, key, outcome string, err error) error {
	switch {
	case err == nil:
		d.event(tool, key, outcome)
		return nil
	case errors.Is(err, ErrNotHolder):
		d.event(tool, key, "lease-lost")
		return errLost
	default:
		// The call ran, but the store does not say how it ended, so a
		// retry finds a key whose holder vanished. Say so on the result.
		d.event(tool, key, "unrecorded")
		return errUnrecorded
	}
}

func asksForInput(r *mcp.CallToolResult) bool {
	return r.InputRequests != nil || r.RequestState != ""
}

// withStatus returns a copy of r whose _meta carries the key and status. It
// never changes r, which the handler may still hold.
func withStatus(r *mcp.CallToolResult, key, status string) *mcp.CallToolResult {
	c := *r
	c.Meta = maps.Clone(r.Meta)
	if c.Meta == nil {
		c.Meta = mcp.Meta{}
	}
	c.Meta[MetaKey] = key
	c.Meta[MetaStatus] = status
	return &c
}

// decodeResult restores a stored result. structuredContent is kept as the
// stored bytes and _meta numbers as json.Number, so a replay carries the
// same values as the first answer.
func decodeResult(b []byte) (*mcp.CallToolResult, error) {
	var r mcp.CallToolResult
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, err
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

func withRetryAfter(code int64, retryAfter time.Duration, msg string) error {
	data, _ := json.Marshal(map[string]int64{"retryAfterMs": retryAfter.Milliseconds()})
	return &jsonrpc.Error{Code: code, Message: msg, Data: data}
}

// retryAfter reads the retryAfterMs hint from an error.
func retryAfter(e *jsonrpc.Error) time.Duration {
	var d struct {
		RetryAfterMs int64 `json:"retryAfterMs"`
	}
	if len(e.Data) == 0 || json.Unmarshal(e.Data, &d) != nil || d.RetryAfterMs < 0 {
		return 0
	}
	return time.Duration(d.RetryAfterMs) * time.Millisecond
}
