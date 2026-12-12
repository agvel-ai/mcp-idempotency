package idempotency

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// CapabilityKey is the key [Advertise] sets in the server's experimental
// capabilities, which [Retry] reads to learn that the server deduplicates.
const CapabilityKey = "idempotency"

// Advertise marks caps as supporting deduplication by idempotency key, so
// clients using [Retry] know that retrying a keyed write is safe. Call it on
// the capabilities you pass in [mcp.ServerOptions], and install [Dedupe].
//
// With no tools named, it promises that every keyed tools/call is
// deduplicated. If [DedupeOptions.Skip] passes some tools through, name the
// tools that are deduplicated instead, so clients do not resend the others.
func Advertise(caps *mcp.ServerCapabilities, tools ...string) {
	if caps.Experimental == nil {
		caps.Experimental = map[string]any{}
	}
	v := map[string]any{"metaKey": MetaKey}
	if len(tools) > 0 {
		v["tools"] = append([]string(nil), tools...)
	}
	caps.Experimental[CapabilityKey] = v
}

// DedupeOptions configures [Dedupe]. The zero value is usable.
type DedupeOptions struct {
	// TTL is how long a result is kept for replay. Default 24h.
	TTL time.Duration
	// Lease is how long a call holds its key before another call may take
	// it over. The middleware renews it while the handler runs, so it only
	// lapses when the process dies or stalls. Default 30s.
	Lease time.Duration
	// InFlightWait is how long a duplicate waits for the call holding its
	// key before it gets a [CodeInProgress] error. Default 5s.
	InFlightWait time.Duration
	// Scope namespaces keys, for example by tenant or by the subject of the
	// caller's bearer token, so two clients cannot collide or read each
	// other's results. Default: one namespace for all callers.
	Scope func(ctx context.Context, req *mcp.CallToolRequest) string
	// Cache reports whether a result is stored for replay. Results that are
	// not stored release the key, so a retry runs the tool again. Default:
	// store every result except an error that sets _meta "retryable": true,
	// which is how a tool says it did nothing and may be called again. An
	// ordinary error result is stored, because the tool may have acted
	// before it failed. Input-required results are never stored.
	Cache func(res *mcp.CallToolResult) bool
	// Skip reports tools whose calls are passed through untouched even when
	// they carry a key. Default: none.
	Skip func(tool string) bool
	// OnEvent, if set, is called for every keyed call with what happened.
	OnEvent func(DedupeEvent)
}

// DedupeEvent reports what [Dedupe] did with a keyed call.
type DedupeEvent struct {
	Tool string
	Key  string
	// Outcome is "executed", "replayed", "in-progress", "conflict",
	// "released", "taken-over", "unknown" (the call was interrupted after it
	// may have acted) or "store-error".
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
	if o.Cache == nil {
		o.Cache = func(r *mcp.CallToolResult) bool {
			retryable, _ := r.Meta["retryable"].(bool)
			return !(r.IsError && retryable)
		}
	}
}

// Dedupe returns server receiving middleware that runs each keyed
// tools/call at most once per key while its record lives. Install it with
// [mcp.Server.AddReceivingMiddleware]. Calls without a key pass through.
func Dedupe(store Store, opts DedupeOptions) mcp.Middleware {
	opts.defaults()
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != "tools/call" {
				return next(ctx, method, req)
			}
			ctr, ok := req.(*mcp.CallToolRequest)
			if !ok || ctr.Params == nil {
				return next(ctx, method, req)
			}
			key, ok := ctr.Params.Meta[MetaKey].(string)
			if !ok || key == "" || (opts.Skip != nil && opts.Skip(ctr.Params.Name)) {
				return next(ctx, method, req)
			}
			if len(key) > MaxKeyLen {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams,
					Message: fmt.Sprintf("%s longer than %d bytes", MetaKey, MaxKeyLen)}
			}
			d := deduper{opts: opts, store: store, next: next}
			return d.serve(ctx, method, ctr, key)
		}
	}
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

func (d *deduper) serve(ctx context.Context, method string, req *mcp.CallToolRequest, key string) (mcp.Result, error) {
	tool := req.Params.Name
	fp, err := Fingerprint(tool, req.Params.Arguments)
	if err != nil {
		return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidParams, Message: err.Error()}
	}
	storeKey := key
	if d.opts.Scope != nil {
		if s := d.opts.Scope(ctx, req); s != "" {
			storeKey = fmt.Sprintf("%d:%s|%s", len(s), s, key)
		}
	}

	deadline := time.Now().Add(d.opts.InFlightWait)
	for {
		rec, err := d.store.Acquire(ctx, storeKey, fp, d.opts.Lease)
		if err != nil {
			// Without the store we cannot promise at-most-once. Fail
			// closed: the caller sees an error it may retry with the key.
			d.event(tool, key, "store-error")
			return nil, inProgress(d.opts.InFlightWait, "idempotency store unavailable: "+err.Error())
		}
		if rec.Fingerprint != fp {
			d.event(tool, key, "conflict")
			return nil, &jsonrpc.Error{Code: CodeKeyConflict,
				Message: fmt.Sprintf("%s %q was already used with a different tool or arguments", MetaKey, key)}
		}
		switch rec.State {
		case Done:
			if bytes.Equal(rec.Result, unknownOutcome) {
				d.event(tool, key, "unknown")
				return nil, &jsonrpc.Error{Code: CodeOutcomeUnknown,
					Message: fmt.Sprintf("an earlier call with %s %q was interrupted; its outcome is unknown", MetaKey, key)}
			}
			res, err := decodeResult(rec.Result)
			if err != nil {
				return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "stored result: " + err.Error()}
			}
			setStatus(res, key, StatusReplayed)
			d.event(tool, key, StatusReplayed)
			return res, nil
		case Acquired:
			if rec.TakenOver {
				d.event(tool, key, "taken-over")
			}
			return d.run(ctx, method, req, storeKey, key, rec)
		case InFlight:
			wait := time.Until(deadline)
			if wait <= 0 {
				d.event(tool, key, "in-progress")
				return nil, inProgress(d.opts.InFlightWait, "another call with this key is still running")
			}
			if err := d.waitFor(ctx, storeKey, wait); err != nil {
				return nil, err
			}
		default:
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "store returned an invalid state"}
		}
	}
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
	if poll > wait {
		poll = wait
	}
	t := time.NewTimer(poll)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-ch:
	case <-t.C:
	}
	return nil
}

// unknownOutcome is stored in place of a result when a call was interrupted
// after it may have acted. It is not JSON, so no result can collide with it.
var unknownOutcome = []byte("idempotency: outcome unknown")

// storeCtx bounds a store call that must outlive the request's context.
func (d *deduper) storeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), d.opts.Lease)
}

func (d *deduper) run(ctx context.Context, method string, req *mcp.CallToolRequest, storeKey, key string, rec Record) (res mcp.Result, err error) {
	tool := req.Params.Name
	// The store holds the key under a lease. Keep it alive until the
	// outcome is recorded, so a slow handler is not mistaken for a dead one.
	stop := make(chan struct{})
	renewed := make(chan struct{})
	go func() {
		defer close(renewed)
		tick := d.opts.Lease / 3
		if tick < time.Millisecond {
			tick = time.Millisecond
		}
		t := time.NewTicker(tick)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				// A failed renewal means the key was taken over;
				// Complete will then fail too, and we report it.
				sctx, cancel := d.storeCtx(ctx)
				_ = d.store.Extend(sctx, storeKey, rec.Token, d.opts.Lease)
				cancel()
			}
		}
	}()

	finished := false
	defer func() {
		if !finished {
			// The handler panicked, maybe after acting. Record that the
			// outcome is unknown, then let the panic go on.
			d.record(ctx, tool, storeKey, key, rec.Token, unknownOutcome, "unknown")
		}
		close(stop)
		<-renewed
	}()

	hctx := context.WithValue(ctx, infoCtx, CallInfo{Key: key, TakenOver: rec.TakenOver})
	res, err = d.next(hctx, method, req)
	finished = true

	ctr, _ := res.(*mcp.CallToolResult)
	var rpcErr *jsonrpc.Error
	switch {
	case ctx.Err() != nil && (err != nil || ctr == nil || ctr.IsError),
		err != nil && !errors.As(err, &rpcErr):
		// Cancelled mid-run, or failed in a way that says nothing about
		// whether it acted. A retry must not run it again.
		d.record(ctx, tool, storeKey, key, rec.Token, unknownOutcome, "unknown")
		return res, err
	case err != nil || ctr == nil || asksForInput(ctr) || !d.opts.Cache(ctr):
		// A protocol error (the call was rejected before it ran), a result
		// that asks for more input, or one the tool marked as retryable.
		sctx, cancel := d.storeCtx(ctx)
		_ = d.store.Release(sctx, storeKey, rec.Token)
		cancel()
		d.event(tool, key, "released")
		if ctr != nil && err == nil && !asksForInput(ctr) {
			setStatus(ctr, key, StatusExecuted)
		}
		return res, err
	}
	enc, mErr := json.Marshal(ctr)
	if mErr != nil {
		d.record(ctx, tool, storeKey, key, rec.Token, unknownOutcome, "unknown")
		return res, err
	}
	d.record(ctx, tool, storeKey, key, rec.Token, enc, StatusExecuted)
	setStatus(ctr, key, StatusExecuted)
	return ctr, nil
}

// record completes the key with data, retrying a failing store briefly while
// the lease is still renewed.
func (d *deduper) record(ctx context.Context, tool, storeKey, key, token string, data []byte, outcome string) {
	var err error
	for i := range 3 {
		sctx, cancel := d.storeCtx(ctx)
		err = d.store.Complete(sctx, storeKey, token, data, d.opts.TTL)
		cancel()
		if err == nil || errors.Is(err, ErrNotHolder) {
			break
		}
		time.Sleep(time.Duration(10<<i) * time.Millisecond)
	}
	if err != nil {
		// The lease lapsed and another call took the key over while this
		// one ran, or the store is down. Both may have run.
		d.event(tool, key, "store-error")
		return
	}
	d.event(tool, key, outcome)
}

func asksForInput(r *mcp.CallToolResult) bool {
	return r.InputRequests != nil || r.RequestState != ""
}

func setStatus(r *mcp.CallToolResult, key, status string) {
	m := maps.Clone(r.Meta)
	if m == nil {
		m = mcp.Meta{}
	}
	m[MetaKey] = key
	m[MetaStatus] = status
	r.Meta = m
}

func decodeResult(b []byte) (*mcp.CallToolResult, error) {
	var r mcp.CallToolResult
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, err
	}
	return &r, nil
}

func inProgress(retryAfter time.Duration, msg string) error {
	data, _ := json.Marshal(map[string]int64{"retryAfterMs": retryAfter.Milliseconds()})
	return &jsonrpc.Error{Code: CodeInProgress, Message: msg, Data: data}
}

// retryAfter reads the retryAfterMs hint from a [CodeInProgress] error.
func retryAfter(e *jsonrpc.Error) time.Duration {
	var d struct {
		RetryAfterMs int64 `json:"retryAfterMs"`
	}
	if len(e.Data) == 0 || json.Unmarshal(e.Data, &d) != nil || d.RetryAfterMs < 0 {
		return 0
	}
	return time.Duration(d.RetryAfterMs) * time.Millisecond
}
