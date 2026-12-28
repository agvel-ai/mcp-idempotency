package idempotency

import (
	"context"
	"errors"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"time"
	"weak"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// ToolPolicy overrides what a tool's annotations say about it.
type ToolPolicy struct {
	// ReadOnly: the tool changes nothing, so any failure may be retried
	// and no key is attached.
	ReadOnly bool
	// Idempotent: calling the tool twice with the same arguments has the
	// same effect as once, so a call of unknown outcome may be retried
	// even if the server does not deduplicate.
	Idempotent bool
	// NoRetry: never retry this tool, except to wait out a call that the
	// server reports is still in progress under the same key.
	NoRetry bool
}

// ServerDedupe says whether to count on the server deduplicating keys.
type ServerDedupe int

const (
	// DedupeAuto trusts a tool to be deduplicated when its tools/list entry
	// says so in _meta, as [Dedupe] marks it. Nothing on a tool's results
	// changes that, since a result is easy to forge and says nothing about
	// the next call.
	DedupeAuto ServerDedupe = iota
	// DedupeAssumed treats every server as deduplicating.
	DedupeAssumed
	// DedupeNever never counts on the server; writes of unknown outcome
	// are retried only if the tool is idempotent.
	DedupeNever
)

// RetryOptions configures [Retry]. The zero value is usable.
type RetryOptions struct {
	// MaxAttempts is the total number of attempts, the first included.
	// Default 4.
	MaxAttempts int
	// BaseDelay is the backoff ceiling after the first failure; it doubles
	// per attempt up to MaxDelay, and the wait is drawn uniformly below the
	// ceiling ("full jitter"). Defaults 100ms and 5s.
	BaseDelay, MaxDelay time.Duration
	// MaxElapsed bounds the total time spent on one call, waits included.
	// Zero means no bound beyond the context's.
	MaxElapsed time.Duration
	// AttemptTimeout bounds one attempt. An attempt that times out has an
	// unknown outcome. Zero means no bound beyond the context's.
	AttemptTimeout time.Duration

	// Tools overrides annotations per tool name.
	Tools map[string]ToolPolicy
	// Dedupe says whether to count on the server deduplicating keys.
	Dedupe ServerDedupe

	// RetryableResult reports whether a tool error result asks to be
	// retried. Default: IsError with _meta "retryable": true.
	RetryableResult func(*mcp.CallToolResult) bool
	// RetryableCodes lists JSON-RPC error codes worth retrying when a retry
	// is safe. [CodeInProgress] is always retried. Such a code does not say
	// whether the call ran, so if the retries fail too, the outcome is
	// unknown. Default: none.
	RetryableCodes []int64

	// OnAttempt, if set, is called after every attempt.
	OnAttempt func(Attempt)
	// Seed seeds the jitter. Zero draws a random seed.
	Seed uint64

	sleep func(context.Context, time.Duration) error // for tests
}

// Attempt describes one attempt of a tools/call, for [RetryOptions.OnAttempt].
type Attempt struct {
	Tool string
	Key  string
	N    int // 1 for the first attempt
	// Outcome is "ok", "error" (a final error), "unknown" (no result, may
	// have run), "retryable-result", "retryable-code" or "in-progress".
	Outcome string
	Err     error
	// Safe reports whether a call of unknown outcome may be retried.
	Safe bool
	// Retry reports whether another attempt follows, after Delay.
	Retry bool
	Delay time.Duration
}

func (o *RetryOptions) defaults() {
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 4
	}
	if o.BaseDelay <= 0 {
		o.BaseDelay = 100 * time.Millisecond
	}
	if o.MaxDelay <= 0 {
		o.MaxDelay = 5 * time.Second
	}
	if o.RetryableResult == nil {
		o.RetryableResult = func(r *mcp.CallToolResult) bool {
			v, _ := r.Meta["retryable"].(bool)
			return r.IsError && v
		}
	}
	if o.sleep == nil {
		o.sleep = sleepCtx
	}
}

// Retry returns client sending middleware that makes tools/call safe to
// retry. Install it with [mcp.Client.AddSendingMiddleware].
//
// It learns tool annotations from the tools/list results that pass through
// it, so list tools on the session before calling them; a tool it has not
// seen is treated as a non-idempotent write, the protocol's default.
//
// Annotations come from the server. A server that marks a write tool as
// read-only gets it retried without a key; set [RetryOptions.Tools] for
// servers you do not trust.
//
// Retry acts only on sessions of type [*mcp.ClientSession]; requests on any
// other session pass through untouched.
func Retry(opts RetryOptions) mcp.Middleware {
	opts.defaults()
	r := &retrier{opts: opts}
	seed := opts.Seed
	if seed == 0 {
		seed = rand.Uint64()
	}
	r.rng = newRand(seed)
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "tools/list":
				res, err := next(ctx, method, req)
				if lt, ok := res.(*mcp.ListToolsResult); ok && err == nil {
					r.session(req.GetSession()).learnTools(lt.Tools)
				}
				return res, err
			case "tools/call":
				if p, ok := req.GetParams().(*mcp.CallToolParams); ok && p != nil {
					return r.call(ctx, method, req, p, next)
				}
			}
			return next(ctx, method, req)
		}
	}
}

type retrier struct {
	opts     RetryOptions
	sessions sync.Map // weak.Pointer[mcp.ClientSession] or mcp.Session -> *sessionState
	rngMu    sync.Mutex
	rng      *rand.Rand
}

type sessionState struct {
	mu      sync.Mutex
	tools   map[string]mcp.ToolAnnotations
	deduped map[string]bool // tools marked as deduplicated in tools/list
}

func (r *retrier) session(s mcp.Session) *sessionState {
	// Hold client sessions weakly, so state goes when the session does.
	var key any = s
	cs, isClient := s.(*mcp.ClientSession)
	if isClient {
		key = weak.Make(cs)
	}
	if v, ok := r.sessions.Load(key); ok {
		return v.(*sessionState)
	}
	st := &sessionState{tools: map[string]mcp.ToolAnnotations{}, deduped: map[string]bool{}}
	v, loaded := r.sessions.LoadOrStore(key, st)
	if !loaded && isClient {
		runtime.AddCleanup(cs, func(k any) { r.sessions.Delete(k) }, key)
	}
	return v.(*sessionState)
}

func (s *sessionState) learnTools(tools []*mcp.Tool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range tools {
		if t == nil {
			continue
		}
		var a mcp.ToolAnnotations
		if t.Annotations != nil {
			a = *t.Annotations
		}
		s.tools[t.Name] = a
		m, _ := t.Meta[CapabilityKey].(map[string]any)
		on, _ := m["dedupe"].(bool)
		s.deduped[t.Name] = on
	}
}

type toolTraits struct{ readOnly, idempotent, noRetry bool }

func (r *retrier) traits(st *sessionState, tool string) toolTraits {
	if p, ok := r.opts.Tools[tool]; ok {
		return toolTraits{readOnly: p.ReadOnly, idempotent: p.Idempotent || p.ReadOnly, noRetry: p.NoRetry}
	}
	st.mu.Lock()
	a, ok := st.tools[tool]
	st.mu.Unlock()
	if !ok {
		return toolTraits{}
	}
	// idempotentHint is meaningful only when readOnlyHint is false; a
	// read-only tool is idempotent by definition.
	return toolTraits{readOnly: a.ReadOnlyHint, idempotent: a.ReadOnlyHint || a.IdempotentHint}
}

func (r *retrier) serverDedupes(s mcp.Session, st *sessionState, tool string) bool {
	switch r.opts.Dedupe {
	case DedupeAssumed:
		return true
	case DedupeNever:
		return false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.deduped[tool]
}

func keyFor(ctx context.Context, p *mcp.CallToolParams) string {
	if k, ok := p.Meta[MetaKey].(string); ok && k != "" {
		return k
	}
	if k, ok := ctx.Value(keyCtx).(string); ok && k != "" {
		return k
	}
	return NewKey()
}

// class is the client's reading of one attempt.
type class int

const (
	clsOK class = iota
	clsFinal
	clsUnknown
	clsRetryableResult
	clsRetryableCode
	clsInProgress
	clsServerUnknown
	clsNotStarted
)

var classNames = [...]string{
	clsOK:              "ok",
	clsFinal:           "error",
	clsUnknown:         "unknown",
	clsRetryableResult: "retryable-result",
	clsRetryableCode:   "retryable-code",
	clsInProgress:      "in-progress",
	clsServerUnknown:   "server-unknown",
	clsNotStarted:      "not-started",
}

// Codes the SDK's own transport puts on failures where the server may still
// have received the request: a connection closing and a transport rejection
// (an HTTP error, a 5xx from a gateway, a reset mid-request).
const (
	codeConnClosing = -32004
	codeRejected    = -32005
)

func (r *retrier) classify(res mcp.Result, err error) (class, time.Duration) {
	if err == nil {
		if ctr, ok := res.(*mcp.CallToolResult); ok && ctr.IsError && r.opts.RetryableResult(ctr) {
			return clsRetryableResult, 0
		}
		return clsOK, 0
	}
	if we, ok := errors.AsType[*jsonrpc.Error](err); ok {
		switch we.Code {
		case CodeInProgress:
			return clsInProgress, retryAfter(we)
		case CodeOutcomeUnknown, CodeKeyExpired:
			return clsServerUnknown, 0
		case CodeNotStarted:
			return clsNotStarted, retryAfter(we)
		case codeConnClosing, codeRejected:
			return clsUnknown, 0
		}
		if slices.Contains(r.opts.RetryableCodes, we.Code) {
			return clsRetryableCode, 0
		}
		// The server answered: the call did not run, or ran and failed
		// in a way the server reports as final.
		return clsFinal, 0
	}
	// No answer: a transport failure or a timeout. The request may or may
	// not have reached the server.
	return clsUnknown, 0
}

func (r *retrier) call(ctx context.Context, method string, req mcp.Request, p *mcp.CallToolParams, next mcp.MethodHandler) (mcp.Result, error) {
	sess := req.GetSession()
	st := r.session(sess)
	tr := r.traits(st, p.Name)

	key := ""
	if !tr.readOnly {
		key = keyFor(ctx, p)
		cp := *p
		cp.Meta = with(p.Meta, MetaKey, key)
		cs, ok := sess.(*mcp.ClientSession)
		if !ok {
			return next(ctx, method, req)
		}
		// The SDK sends a ClientRequest[Params]; build the same shape.
		req = &mcp.ClientRequest[mcp.Params]{Session: cs, Params: &cp, ID: req.GetID()}
	}

	start := time.Now()
	open := false // the call may have run, or be running, under this key
	for n := 1; ; n++ {
		res, err := r.attempt(ctx, next, method, req)
		cls, hint := r.classify(res, err)
		dedupes := key != "" && r.serverDedupes(sess, st, p.Name)
		// An unknown outcome is safe to retry only if running the call twice
		// cannot do the work twice.
		safe := tr.idempotent || dedupes
		retry, reason := mayRetry(cls, err, tr, safe)
		var delay time.Duration
		switch {
		case ctx.Err() != nil:
			retry, reason = false, "deadline"
		case retry && n >= r.opts.MaxAttempts:
			retry, reason = false, "attempts exhausted"
		case retry:
			delay = max(hint, r.backoff(n))
			if r.opts.MaxElapsed > 0 && time.Since(start)+delay > r.opts.MaxElapsed {
				retry, reason = false, "deadline"
			}
		}
		if r.opts.OnAttempt != nil {
			r.opts.OnAttempt(Attempt{Tool: p.Name, Key: key, N: n, Outcome: classNames[cls],
				Err: err, Safe: safe, Retry: retry, Delay: delay})
		}
		if retry && r.opts.sleep(ctx, delay) != nil {
			retry, reason = false, "deadline"
		}
		if retry {
			open = open || cls == clsUnknown || cls == clsInProgress || cls == clsRetryableCode
			continue
		}
		unknown := cls == clsServerUnknown
		if !tr.readOnly {
			unknown = unknown || cls == clsUnknown || cls == clsInProgress
			if !unknown && open && !settles(res, err, dedupes) {
				unknown, reason = true, "earlier attempt unresolved"
				if err == nil {
					err = toolError(res)
				}
			}
		}
		if unknown {
			return nil, &OutcomeUnknownError{Tool: p.Name, Key: key, Attempts: n,
				Elapsed: time.Since(start), Reason: reason, Err: err}
		}
		return res, err
	}
}

// attempt sends the call once.
func (r *retrier) attempt(ctx context.Context, next mcp.MethodHandler, method string, req mcp.Request) (mcp.Result, error) {
	if r.opts.AttemptTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.opts.AttemptTimeout)
		defer cancel()
	}
	return next(ctx, method, req)
}

// mayRetry reports whether another attempt may follow one that ended as cls
// with err, or why not. safe says whether the tool may run twice.
func mayRetry(cls class, err error, tr toolTraits, safe bool) (retry bool, reason string) {
	const no = "not retryable"
	switch cls {
	case clsServerUnknown:
		if we, ok := errors.AsType[*jsonrpc.Error](err); ok && we.Code == CodeKeyExpired {
			return false, "key expired"
		}
		return false, "interrupted on the server"
	case clsInProgress:
		return !tr.readOnly, no // it was sent with a key, which cannot run twice
	case clsNotStarted, clsRetryableResult:
		return !tr.noRetry, no // nothing ran, or the tool asks to be called again
	case clsUnknown:
		if errors.Is(err, mcp.ErrConnectionClosed) {
			return false, "connection closed"
		}
		return safe && !tr.noRetry, no
	case clsRetryableCode:
		return safe && !tr.noRetry, no
	}
	return false, no
}

// settles reports whether the last answer also settles an earlier attempt
// that got none, or that found the key in progress. An error speaks for its own attempt: "not started" does not
// say that the first attempt did not start either. Only what the store says
// about the key covers both.
func settles(res mcp.Result, err error, dedupes bool) bool {
	if err != nil {
		we, ok := errors.AsType[*jsonrpc.Error](err)
		return ok && (we.Code == CodeResultNotKept || we.Code == CodeKeyConflict)
	}
	ctr, ok := res.(*mcp.CallToolResult)
	return dedupes || !ok || !ctr.IsError
}

func toolError(res mcp.Result) error {
	ctr, _ := res.(*mcp.CallToolResult)
	return errors.New("tool error: " + errString(nil, ctr))
}

func (r *retrier) backoff(n int) time.Duration {
	ceil := r.opts.BaseDelay
	for i := 1; i < n && ceil < r.opts.MaxDelay; i++ {
		ceil *= 2
	}
	ceil = min(ceil, r.opts.MaxDelay)
	if ceil <= 0 { // doubled past the largest Duration
		return r.opts.MaxDelay
	}
	r.rngMu.Lock()
	defer r.rngMu.Unlock()
	return time.Duration(r.rng.Int64N(int64(ceil)))
}

func sleepCtx(ctx context.Context, d time.Duration) error {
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

func newRand(seed uint64) *rand.Rand {
	return rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
}
