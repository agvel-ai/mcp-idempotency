package postgresstore

import (
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
)

// quick settles the two common cases in one statement: it takes a key that has
// no row, or reads the row of one that is done or held. ok is false in all other
// cases, which are for claim. stall, unless empty, becomes the transaction's
// idle_in_transaction_session_timeout if the key is taken.
//
// Like claim, it inserts only under the key's lock. It needs read committed.
func (s *Store) quick(ctx context.Context, q querier, key, fingerprint, token string, lease, keep time.Duration, stall string) (rec idempotency.Record, ok bool, err error) {
	var took, done bool
	var set sql.NullString
	var isolation string
	err = q.QueryRowContext(ctx, `WITH took AS (
			INSERT INTO `+s.table+` (key, fingerprint, token, until, forget_at)
			SELECT $1::bytea, $2::text, $3::text, `+after("$4")+`, `+after("$5")+`
			WHERE pg_try_advisory_xact_lock($6)
			ON CONFLICT (key) DO NOTHING
			RETURNING fence, fingerprint
		)
		SELECT true, false, fence, fingerprint, NULL::bytea, clock_timestamp(), current_setting('transaction_isolation'),
			CASE WHEN $7::text <> '' THEN set_config('idle_in_transaction_session_timeout', $7::text, true) END
		FROM took
		UNION ALL
		SELECT false, done, fence, fingerprint, result, clock_timestamp(), current_setting('transaction_isolation'), NULL
		FROM `+s.table+`
		WHERE key = $1::bytea AND forget_at > clock_timestamp() AND (done OR until > clock_timestamp())
			AND NOT EXISTS (SELECT FROM took)`,
		[]byte(key), fingerprint, token, lease.Microseconds(), lease.Microseconds()+keep.Microseconds(), s.lockID(key), stall).
		Scan(&took, &done, &rec.Fence, &rec.Fingerprint, &rec.Result, &rec.Now, &isolation, &set)
	if err == nil && isolation != "read committed" || sqlState(err) == serializationFailure {
		s.strict.Store(true)
	}
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return idempotency.Record{}, false, nil
	case err != nil:
		return idempotency.Record{}, false, err
	case took:
		rec.State, rec.Token = idempotency.Acquired, token
	case done:
		rec.State = idempotency.Done
	default:
		rec.State = idempotency.InFlight
	}
	return rec, true, nil
}

// claim takes the key if it may, in as many steps as it needs. The transaction
// it runs in then holds the key's lock until it ends.
func (s *Store) claim(ctx context.Context, tx *sql.Tx, key, fingerprint, token string, lease, keep time.Duration) (idempotency.Record, error) {
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock($1)`, s.lockID(key)).Scan(&locked); err != nil {
		return idempotency.Record{}, err
	}
	if !locked {
		// Someone is claiming the key, or runs a transaction under it. Whose
		// call it is shows once that is over.
		return idempotency.Record{State: idempotency.InFlight, Fingerprint: fingerprint}, nil
	}
	r, err := s.peek(ctx, tx, key, ` FOR UPDATE`)
	if err != nil {
		return idempotency.Record{}, err
	}
	rec := idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint, Token: token}
	switch {
	case r.State == idempotency.Free:
	case r.State == idempotency.Lapsed && r.Fingerprint == fingerprint:
		rec.TakenOver, rec.Vanished = true, r.Fence
	default: // Lapsed: only a retry of the same call may take the key over
		return r.Record, nil
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM `+s.table+` WHERE key = $1`, []byte(key)); err != nil {
		return idempotency.Record{}, err
	}
	err = tx.QueryRowContext(ctx, `INSERT INTO `+s.table+` (key, fingerprint, token, until, forget_at)
		VALUES ($1, $2, $3, `+after("$4")+`, `+after("$5")+`) RETURNING fence, clock_timestamp()`,
		[]byte(key), fingerprint, rec.Token, lease.Microseconds(), lease.Microseconds()+keep.Microseconds()).Scan(&rec.Fence, &rec.Now)
	return rec, err
}

// Acquire implements [idempotency.Store].
func (s *Store) Acquire(ctx context.Context, key, fingerprint string, lease, keep time.Duration) (idempotency.Record, error) {
	rec, err := s.acquire(ctx, key, fingerprint, lease, keep)
	if err != nil {
		return idempotency.Record{}, wrap("acquire", err)
	}
	return rec, nil
}

func (s *Store) acquire(ctx context.Context, key, fingerprint string, lease, keep time.Duration) (rec idempotency.Record, err error) {
	if err := s.sweep(ctx, auto{s}); err != nil && sqlState(err) != serializationFailure {
		return rec, err
	}
	token := rand.Text()
	if !s.strict.Load() {
		conn, err := s.db.Conn(ctx)
		if err != nil {
			return rec, err
		}
		rec, ok, err := s.quick(ctx, conn, key, fingerprint, token, lease, keep, "")
		conn.Close()
		switch {
		case ok:
			return rec, nil
		case err != nil && !refused(err):
			return s.lostClaim(ctx, key, lease, keep, idempotency.Record{Fingerprint: fingerprint, Token: token}, err)
		}
	}
	err = s.within(ctx, func(tx *sql.Tx) (err error) {
		rec, err = s.claim(ctx, tx, key, fingerprint, token, lease, keep)
		return err
	})
	if err != nil && rec.State == idempotency.Acquired {
		return s.lostClaim(ctx, key, lease, keep, rec, err)
	}
	return rec, err
}

const serializationFailure = "40001"

// sqlState returns the database's code for err, or "". Drivers for PostgreSQL
// agree on the method.
func sqlState(err error) string {
	if e, ok := errors.AsType[interface {
		error
		SQLState() string
	}](err); ok {
		return e.SQLState()
	}
	return ""
}

// refused reports whether err proves that a statement run on its own changed
// nothing, because the database turned it down. An error that may also come after
// the commit, when the session is cut off, proves nothing.
func refused(err error) bool {
	state := sqlState(err)
	for _, cut := range []string{"08", "40003", "57P", "58", "XX"} {
		if strings.HasPrefix(state, cut) {
			return false
		}
	}
	return state != ""
}

// settleTimeout bounds how long Acquire takes to find out what became of a claim
// without an answer.
const settleTimeout = 5 * time.Second

// lostClaim finds out what became of a claim that failed with cause, which does
// not say if it was committed. If it was, the call holds the key after all, as
// was says.
//
// If ctx ends, it returns at once, and a key that was taken is given back later.
func (s *Store) lostClaim(ctx context.Context, key string, lease, keep time.Duration, was idempotency.Record, cause error) (idempotency.Record, error) {
	type answer struct {
		rec idempotency.Record
		err error
	}
	found := make(chan answer)
	go func() {
		settle, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
		defer cancel()
		rec, err := s.findClaim(settle, ctx, key, lease, keep, was, cause)
		select {
		case found <- answer{rec, err}:
		case <-ctx.Done():
			// If this fails too, the hold lapses.
			switch {
			case err != nil || rec.State != idempotency.Acquired:
			case rec.TakenOver:
				// The key says that an earlier call vanished, so it must stay.
				s.Extend(settle, key, rec.Token, 0)
			default:
				s.Release(settle, key, rec.Token)
			}
		}
	}()
	select {
	case a := <-found:
		return a.rec, a.err
	case <-ctx.Done():
		return idempotency.Record{}, cause
	}
}

// findClaim does the work of lostClaim, for a caller that is there until caller
// ends.
//
// If the claim was not committed, it may still be on its way to the database. An
// expired row then keeps it from taking the key for a call that has given up: a
// claim in one statement does not touch a key that has a row.
//
// After [driver.ErrBadConn] it claims the key again instead of giving up. Most
// often the connection had died before the claim was sent, but not every driver
// says so only then.
func (s *Store) findClaim(ctx, caller context.Context, key string, lease, keep time.Duration, was idempotency.Record, cause error) (idempotency.Record, error) {
	var rec idempotency.Record
	known := false
	look := func(tx *sql.Tx, r row) (err error) {
		rec, known = idempotency.Record{}, false
		if r.token == was.Token {
			rec, known = was, true
			rec.State, rec.Fence = idempotency.Acquired, r.Fence
			return tx.QueryRowContext(ctx, `SELECT clock_timestamp()`).Scan(&rec.Now)
		}
		if errors.Is(cause, driver.ErrBadConn) && caller.Err() == nil {
			rec, err = s.claim(ctx, tx, key, was.Fingerprint, was.Token, lease, keep)
			if rec.State == idempotency.Acquired {
				was = rec // if this answer gets lost too
			}
			known = err == nil
			return err
		}
		if r.State != idempotency.Free {
			return nil
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO `+s.table+` (key, fingerprint, token, until, forget_at)
			VALUES ($1, $2, $3, `+after("$4")+`, clock_timestamp())
			ON CONFLICT (key) DO UPDATE SET until = excluded.until`, []byte(key), was.Fingerprint, was.Token, time.Minute.Microseconds())
		return err
	}
	// What lost the answer may take a moment to pass.
	err := s.settled(ctx, key, look)
	for pause := 20 * time.Millisecond; err != nil && ctx.Err() == nil; pause *= 2 {
		time.Sleep(pause)
		err = s.settled(ctx, key, look)
	}
	switch {
	case err != nil:
		return idempotency.Record{}, fmt.Errorf("%w; finding out if the key is held: %w", cause, err)
	case !known:
		return idempotency.Record{}, cause
	}
	return rec, nil
}

// settled calls fn with the key's row once no transaction holds the key: a
// session whose connection was lost may still be busy committing.
func (s *Store) settled(ctx context.Context, key string, fn func(*sql.Tx, row) error) error {
	return s.within(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, s.lockID(key)); err != nil {
			return err
		}
		r, err := s.peek(ctx, tx, key, ` FOR UPDATE`)
		if err != nil {
			return err
		}
		return fn(tx, r)
	})
}
