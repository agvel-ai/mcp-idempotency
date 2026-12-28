package idempotency

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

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
	rec := &c.rec
	for {
		began := time.Now()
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
		if res, answered, err := c.answer(ctx, rec); answered {
			return res, err
		}
	}
}

// answer answers a duplicate from what the store says about its key, or waits
// for the call that holds it and reports false.
func (c *call) answer(ctx context.Context, rec *Record) (res mcp.Result, answered bool, err error) {
	if !fingerprintMatches(rec.Fingerprint, c.fp) {
		c.event("conflict")
		return nil, true, &jsonrpc.Error{Code: CodeKeyConflict,
			Message: fmt.Sprintf("%s %q was already used with a different tool or arguments", MetaKey, c.key)}
	}
	switch rec.State {
	case Done:
		switch {
		case isUnknown(rec.Result):
			c.event("unknown")
			return nil, true, c.unknown("was interrupted")
		case bytes.Equal(rec.Result, resultNotKept):
			c.event("not-kept")
			return nil, true, c.notKept()
		}
		stored, err := decodeResult(rec.Result)
		if err != nil {
			return nil, true, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "stored result: " + err.Error()}
		}
		c.event(StatusReplayed)
		return c.withStatus(stored, StatusReplayed), true, nil
	case InFlight:
		wait := time.Until(c.deadline)
		if wait <= 0 {
			return nil, true, c.inProgress("another call with this key is still running")
		}
		if err := c.waitFor(ctx, wait); err != nil {
			return nil, true, err
		}
		return nil, false, nil
	case Lapsed:
		// This starts an input-required flow over, one of whose later rounds
		// vanished. Take that round over.
		c.fp = rec.Fingerprint
		return nil, false, nil
	}
	return nil, true, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: "store returned an invalid state"}
}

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

// storeCtx bounds a store call that must outlive the request's context.
func (c *call) storeCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), c.opts.Lease)
}

// runsOnce reports whether nothing but this call can ever run the tool under
// its key, even after another call takes the key over.
func (c *call) runsOnce() bool { return c.effect == OneShot && c.opts.Check == nil }

// run runs the tool, or settles the call that vanished before it, while
// holding the key under rec, which was acquired at began or later.
func (c *call) run(ctx context.Context, rec *Record, began time.Time) (mcp.Result, error) {
	info := CallInfo{Key: c.key, TakenOver: rec.TakenOver, Fence: rec.Fence}
	hctx, cancelHandler := context.WithCancelCause(context.WithValue(ctx, infoCtx, info))
	defer cancelHandler(nil)
	lease := renewal{c: c, ctx: ctx, token: rec.Token, held: began, cancel: cancelHandler}
	lease.start()
	finished := false
	defer func() {
		lease.stop()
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
			res, settled, err := c.settleVanished(hctx, rec, info, &lease)
			if settled {
				finished = true
				return res, err
			}
			renew = true
		}
	}
	if err := c.ready(ctx, rec, renew, &lease); err != nil {
		finished = true
		return nil, err
	}

	res, err := c.next(hctx, c.method, c.takeReq())
	finished = true
	lease.stop()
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
func (c *call) ready(ctx context.Context, rec *Record, renew bool, lease *renewal) error {
	if ctx.Err() != nil {
		lease.stop()
		if rec.TakenOver {
			c.endLease(ctx, rec)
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
	lease.stop()
	const why = "could not hold on to the key until the call ran: "
	if !rec.TakenOver && c.release(ctx, rec) == nil {
		return c.notStarted(why + err.Error())
	}
	return c.inProgress(why + err.Error())
}

// settleVanished deals with a key taken over from a OneShot call that
// vanished. It reports false if that call certainly did nothing, so that this
// one has to run the tool.
func (c *call) settleVanished(ctx context.Context, rec *Record, info CallInfo, lease *renewal) (res mcp.Result, settled bool, err error) {
	if c.opts.Check == nil {
		lease.stop()
		c.finish(ctx, rec, unknownOutcome(rec.Vanished), "unknown")
		return nil, true, c.unknown("was interrupted before it finished")
	}
	v, err := c.opts.Check(ctx, c.req, info)
	switch {
	case err == nil && v.Finding == DidNotHappen:
		c.event("checked-did-not-happen")
		return nil, false, nil
	case err == nil && v.Finding == Happened:
		lease.stop()
		c.event("checked-happened")
		data := resultNotKept
		if v.Result != nil {
			data, _ = c.encode(v.Result, rec.Fence)
		}
		// The call happened, whether or not the store can be told.
		c.complete(ctx, rec.Token, data)
		if v.Result == nil {
			return nil, true, c.notKept()
		}
		return c.withStatus(v.Result, StatusReplayed), true, nil
	}
	lease.stop()
	c.interrupted(ctx, rec)
	what := "was interrupted, and it is not clear yet whether it took effect"
	if err != nil {
		what += ": " + err.Error()
	}
	return nil, true, c.unsettled(what)
}

// refused reports whether err says the call was turned down before its tool
// ran, as the SDK answers for an unknown tool. The error must be bare: one
// wrapped in another, or with any other code, may come from a server the tool
// called after it acted.
func refused(err error) bool {
	we, ok := err.(*jsonrpc.Error)
	return ok && (we.Code == jsonrpc.CodeInvalidParams || we.Code == jsonrpc.CodeMethodNotFound)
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
		return c.settle("unknown", c.endLease(ctx, rec))
	}
	return c.finish(ctx, rec, unknownOutcome(rec.Fence), "unknown")
}

// endLease lets the next call with the key take it over at once.
func (c *call) endLease(ctx context.Context, rec *Record) error {
	return c.persist(ctx, func(ctx context.Context) error {
		return c.store.Extend(ctx, c.storeKey, rec.Token, 0)
	})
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
