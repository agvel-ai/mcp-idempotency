package postgresstore

import (
	"context"
	"crypto/rand"
	"database/sql"
	"math"
	"strconv"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/internal/sqltx"
)

// idleTimeout is d as a value for idle_in_transaction_session_timeout.
func idleTimeout(d time.Duration) string {
	return strconv.FormatInt(min(max(d.Milliseconds(), 1), math.MaxInt32), 10)
}

// Begin implements [idempotency.TxStore]. The database ends the session of a
// tool that leaves the transaction idle for longer than lease, which rolls it
// back.
func (s *Store) Begin(ctx context.Context, key, fingerprint string, lease, keep time.Duration) (idempotency.Record, idempotency.Tx, error) {
	tx, cancel, err := sqltx.Begin(ctx, s.db, readCommitted)
	if err != nil {
		return idempotency.Record{}, nil, wrap("begin", err)
	}
	c := &sqltx.Claim{Tx: tx, End: cancel}
	// The claim is a hold that has lapsed already. Nobody sees it, unless the
	// tool commits on its own: then the key is found abandoned, not free.
	token := rand.Text()
	rec, ok, err := s.quick(ctx, tx, key, fingerprint, token, 0, keep, idleTimeout(lease))
	if err == nil && !ok {
		rec, err = s.claim(ctx, tx, key, fingerprint, token, 0, keep)
		if err == nil && rec.State == idempotency.Acquired {
			_, err = tx.ExecContext(ctx, `SELECT set_config('idle_in_transaction_session_timeout', $1, true)`, idleTimeout(lease))
		}
	}
	if err == nil && rec.State == idempotency.Acquired {
		err = c.Mark(ctx)
	}
	if err != nil || rec.State != idempotency.Acquired {
		c.Rollback()
		return rec, nil, wrap("begin", err)
	}
	c.Save = func(ctx context.Context, result []byte) error {
		if err := s.complete(ctx, tx, key, rec.Token, result, keep); err != nil {
			return err
		}
		return s.sweep(ctx, tx)
	}
	c.Settle = func(ctx context.Context, result []byte) (committed bool, err error) {
		err = s.settled(ctx, key, func(tx *sql.Tx, r row) error {
			if r.token != rec.Token {
				return nil
			}
			committed = true
			if r.State == idempotency.Done {
				return nil
			}
			return s.complete(ctx, tx, key, rec.Token, result, keep) // the tool committed by itself
		})
		return committed, err
	}
	return rec, c, nil
}
