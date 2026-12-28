package idempotency

import (
	"context"
	"database/sql"
	"errors"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// TxFromContext returns the transaction a [Transactional] tool must do all its
// writes in. [Dedupe] ends it: the tool must neither commit it nor roll it
// back. It is nil for any other tool.
//
// The tool has half of [DedupeOptions.Lease] to finish; then its context ends,
// because an open transaction holds up others. If a statement fails, the tool
// should return an error result, and all it wrote is rolled back.
func TxFromContext(ctx context.Context) *sql.Tx {
	tx, _ := ctx.Value(txCtx).(*sql.Tx)
	return tx
}

// serveTx serves a call to a Transactional tool. The claim on the key, the
// tool's writes and the result are one transaction, so there is no moment at
// which a crash leaves one without the others, and no lease to wait for.
func (c *call) serveTx(ctx context.Context) (mcp.Result, error) {
	store := c.store.(TxStore) // checked by Dedupe
	for {
		// A database with one writer makes Begin wait, maybe for the very
		// call this one repeats.
		bctx, cancel := context.WithDeadline(ctx, c.deadline)
		rec, tx, err := store.Begin(bctx, c.storeKey, c.fp, c.opts.Lease, c.opts.TTL)
		timedOut := bctx.Err() != nil && ctx.Err() == nil
		cancel()
		switch {
		case err != nil && timedOut:
			return nil, c.inProgress("the store is busy, maybe with another call with this key")
		case err != nil:
			return nil, c.unavailable(err)
		case rec.State == Acquired:
			return c.runTx(ctx, rec, tx)
		}
		if res, err, answered := c.answer(ctx, rec); answered {
			return res, err
		}
	}
}

func (c *call) runTx(ctx context.Context, rec Record, tx Tx) (mcp.Result, error) {
	defer tx.Rollback() // also when the handler panics
	if rec.TakenOver {
		// The key was held outside a transaction: the tool was not
		// Transactional then, or ended its transaction itself.
		c.event("taken-over")
		return nil, c.commit(ctx, tx, unknownOutcome(rec.Vanished), "unknown", c.unknown("was interrupted before it finished"))
	}
	if err := c.misdated(rec); err != nil {
		return nil, err
	}

	hctx, cancel := context.WithTimeout(ctx, c.opts.Lease/2)
	defer cancel()
	hctx = context.WithValue(hctx, infoCtx, CallInfo{Key: c.key, Fence: rec.Fence})
	res, err := c.next(context.WithValue(hctx, txCtx, tx.SQL()), c.method, c.req)

	ctr, _ := res.(*mcp.CallToolResult)
	switch {
	case err != nil && refused(err):
		return res, c.rollBack(ctx, tx, "released", err)
	case err != nil, hctx.Err() != nil && (ctr == nil || ctr.IsError):
		return nil, c.rollBack(ctx, tx, "rolled-back", rolledBack("it failed: "+errString(err, ctr)))
	case ctr == nil:
		return nil, c.rollBack(ctx, tx, "rolled-back", &jsonrpc.Error{Code: jsonrpc.CodeInternalError,
			Message: "idempotency: a Transactional tool must return a tool result; the call was rolled back"})
	case asksForInput(ctr):
		if err := c.rollBack(ctx, tx, "released", nil); err != nil {
			return nil, err
		}
		return ctr, nil
	case ctr.IsError && !c.opts.Cache(ctr):
		if err := c.rollBack(ctx, tx, "released", nil); err != nil {
			return nil, err
		}
		return withStatus(ctr, c.key, StatusReleased), nil
	case ctr.IsError:
		// Keep the answer but not what the tool wrote before it failed.
		sctx, cancel := c.storeCtx(ctx)
		err := tx.Undo(sctx)
		cancel()
		if err != nil {
			return nil, c.rollBack(ctx, tx, "rolled-back", rolledBack(err.Error()))
		}
	}
	data, outcome := c.encode(ctr, rec.Fence)
	if !ctr.IsError && !c.opts.Cache(ctr) {
		// It did its work, so its writes stay, and with them the key.
		data, outcome = resultNotKept, "not-kept"
	}
	if err := c.commit(ctx, tx, data, outcome, nil); err != nil {
		return nil, err
	}
	return withStatus(ctr, c.key, StatusExecuted), nil
}

// commit commits the call's writes with data as its result, and returns then
// if that worked.
func (c *call) commit(ctx context.Context, tx Tx, data []byte, outcome string, then error) error {
	sctx, cancel := c.storeCtx(ctx)
	defer cancel()
	switch err := tx.Commit(sctx, data); {
	case err == nil:
		c.event(outcome)
		return then
	case errors.Is(err, ErrRolledBack):
		c.event("rolled-back")
		return rolledBack(err.Error())
	default:
		// The database did not say whether it committed. Asking again with
		// the same key is safe, and finds out.
		return c.inProgress("the commit was not confirmed; call again with the same key to learn the outcome: " + err.Error())
	}
}

// rollBack undoes the call and returns then. But a tool may have ended the
// transaction itself, against the rules, and not every driver says so.
func (c *call) rollBack(ctx context.Context, tx Tx, outcome string, then error) error {
	tx.Rollback()
	sctx, cancel := c.storeCtx(ctx)
	defer cancel()
	switch rec, err := c.store.Lookup(sctx, c.storeKey); {
	case err != nil:
		return c.inProgress("the call failed, and it is not clear yet that it was rolled back; call again with the same key: " + err.Error())
	case rec.State == Free:
		c.event(outcome)
		return then
	case rec.State == Lapsed:
		// The claim was committed, and with it what the tool wrote. The next
		// retry finds it and records that the outcome is unknown.
		c.event("unknown")
		return c.unknown("ended its transaction itself and then failed")
	}
	return c.inProgress("the call was rolled back, and another one with this key has begun")
}

func rolledBack(why string) error {
	return withRetryAfter(CodeNotStarted, 0, "the call was rolled back and left nothing behind: "+why)
}
