package idempotency

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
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
