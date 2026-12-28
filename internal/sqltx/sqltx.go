// Package sqltx holds what the SQL stores share: mostly transactions that outlive
// the context they were begun with, and [idempotency.Tx] on top of one.
package sqltx

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/ashwingopalsamy/mcp-idempotency"
)

// savepoint marks the point between the claim and the tool's writes.
const savepoint = "mcp_idempotency_call"

// Beginner is a [*sql.DB] or [*sql.Conn].
type Beginner interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

// Begin begins a transaction. ctx bounds the wait for it, but, unlike with
// BeginTx, does not roll it back when it ends later. The caller must call
// cancel once the transaction is over.
func Begin(ctx context.Context, db Beginner, opts *sql.TxOptions) (tx *sql.Tx, cancel context.CancelFunc, err error) {
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, cancel)
	tx, err = db.BeginTx(life, opts)
	if !stop() {
		// ctx ended, and cancelled the transaction or is about to.
		if err == nil {
			tx.Rollback()
		}
		err = context.Cause(ctx)
	}
	if err != nil {
		cancel()
		return nil, nil, err
	}
	return tx, cancel, nil
}

// Claim is an [idempotency.Tx].
type Claim struct {
	Tx *sql.Tx
	// Save writes the result to the key's row through Tx.
	Save func(ctx context.Context, result []byte) error
	// Settle finds out, outside Tx, what became of the claim after a commit
	// failed. It stores result if the tool committed Tx itself.
	Settle func(ctx context.Context, result []byte) (committed bool, err error)
	// Sync, unless nil, waits until a commit is sure to last. It is called after
	// End.
	Sync func() error
	// End frees what Tx used.
	End func()
}

// Mark sets the point that Undo goes back to. Call it after the claim is made.
func (c *Claim) Mark(ctx context.Context) error {
	_, err := c.Tx.ExecContext(ctx, "SAVEPOINT "+savepoint)
	return err
}

// SQL implements [idempotency.Tx].
func (c *Claim) SQL() *sql.Tx { return c.Tx }

// Undo implements [idempotency.Tx].
func (c *Claim) Undo(ctx context.Context) error {
	_, err := c.Tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+savepoint)
	return err
}

// Commit implements [idempotency.Tx].
func (c *Claim) Commit(ctx context.Context, result []byte) error {
	err := c.Save(ctx, result)
	if err == nil {
		err = c.Tx.Commit()
	}
	if err == nil {
		c.End()
		if c.Sync == nil {
			return nil
		}
		return c.Sync()
	}
	c.Rollback()
	committed, sErr := c.Settle(ctx, result)
	switch {
	case sErr != nil:
		return fmt.Errorf("%w; finding out if it committed: %w", err, sErr)
	case committed:
		return nil
	}
	return fmt.Errorf("%w: %w", idempotency.ErrRolledBack, err)
}

// Rollback implements [idempotency.Tx].
func (c *Claim) Rollback() error {
	defer c.End()
	return c.Tx.Rollback()
}

// Changed returns [idempotency.ErrNotHolder] if a statement that should change the
// row of a key changed none.
func Changed(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	return idempotency.ErrNotHolder
}
