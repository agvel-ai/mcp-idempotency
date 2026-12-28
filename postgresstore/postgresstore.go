// Package postgresstore is an [idempotency.Store] in PostgreSQL, for servers on
// any number of machines.
//
// It is also an [idempotency.TxStore]: an [idempotency.Transactional] tool that
// keeps its data in the same database acts exactly once, wherever a server
// dies.
//
// It uses database/sql and brings no driver. With pgx, open the database through
// github.com/jackc/pgx/v5/stdlib; stdlib.OpenDBFromPool shares a pgx pool.
//
// The records are as durable as the database makes them. With synchronous_commit
// off, or after a failover to a replica that lagged behind, a record can be lost
// after its call ran, and a retry then runs the call again.
//
// Leases and expiry go by the database's clock, so the servers' clocks do not
// matter. A connection pooler in transaction mode works: nothing is kept in the
// session between transactions.
package postgresstore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	mathrand "math/rand/v2"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/internal/sqltx"
)

// DefaultTable is the table used if [Options] names none.
const DefaultTable = "mcp_idempotency_keys"

// One call in sweepEvery deletes the expired rows on sweepPages pages of the
// table. An index on forget_at would find them faster, but then every call would
// pay to keep it. 32 calls fill 16 pages at most, since PostgreSQL stores a large
// result elsewhere, so the sweeps go round faster than the table grows.
const (
	sweepEvery = 32
	sweepPages = 64
)

// Options configures [New].
type Options struct {
	// Table is the name of the table, with its schema if it needs one, such
	// as "app.idempotency". Default [DefaultTable].
	Table string
}

// Store is an [idempotency.TxStore] in a PostgreSQL table. Create one with
// [New].
type Store struct {
	db    *sql.DB
	table string        // quoted
	calls atomic.Uint64 // counts towards sweepEvery, and says which pages are next
	// strict is set once it shows that transactions here are stricter than read
	// committed unless they say otherwise. Statements then run in one that does,
	// or they would fail whenever two calls overlap.
	strict atomic.Bool
}

var _ idempotency.TxStore = (*Store)(nil)

// New returns a store that uses the table [Schema] creates. It does not create
// the table, and does not close db.
func New(db *sql.DB, opts Options) (*Store, error) {
	table, err := quote(opts.Table)
	if err != nil {
		return nil, err
	}
	s := &Store{db: db, table: table}
	// Servers that never last long would otherwise all sweep the same pages.
	s.calls.Store(mathrand.Uint64N(1<<32) * sweepEvery)
	return s, nil
}

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,49}(\.[A-Za-z_][A-Za-z0-9_]{0,49})?$`)

// quote returns the quoted table name.
func quote(name string) (string, error) {
	if name == "" {
		name = DefaultTable
	}
	if !identifier.MatchString(name) {
		return "", fmt.Errorf("postgresstore: %q is not a plain table name", name)
	}
	return `"` + strings.ReplaceAll(name, ".", `"."`) + `"`, nil
}

// Schema returns the statement that creates the table if it does not exist, for a
// migration.
func Schema(opts Options) (string, error) {
	table, err := quote(opts.Table)
	if err != nil {
		return "", err
	}
	// The key is bytea because it holds bytes a client chose, and text cannot
	// hold a zero byte. Every claim inserts a new row, whose identity number is
	// the fence. Each row is updated once or more, and with room on its page and
	// no index on what changes, that costs no index write.
	return `CREATE TABLE IF NOT EXISTS ` + table + ` (
	key         bytea       PRIMARY KEY,
	fence       bigint      GENERATED ALWAYS AS IDENTITY,
	fingerprint text        NOT NULL,
	token       text        NOT NULL,
	done        boolean     NOT NULL DEFAULT false,
	until       timestamptz NOT NULL, -- lease end while held, replay end once done
	forget_at   timestamptz NOT NULL, -- when the row may be deleted
	result      bytea
) WITH (fillfactor = 70);
`, nil
}

// lockID is the number of the advisory lock that stands for a key. Two keys can
// share one, which only makes one wait for the other.
func (s *Store) lockID(key string) int64 {
	h := sha256.New()
	fmt.Fprintf(h, "%s\x00%s", s.table, key)
	return int64(binary.BigEndian.Uint64(h.Sum(nil)))
}

var readCommitted = &sql.TxOptions{Isolation: sql.LevelReadCommitted}

// after is an SQL expression for the database's time plus a number of
// microseconds.
func after(param string) string {
	return `clock_timestamp() + ` + param + `::bigint * interval '1 microsecond'`
}

func wrap(op string, err error) error {
	if err == nil || errors.Is(err, idempotency.ErrNotHolder) {
		return err
	}
	return fmt.Errorf("postgresstore: %s: %w", op, err)
}

// row is what the table says about a key.
type row struct {
	idempotency.Record
	token string
}

type querier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// peek reads a key's row. suffix may lock it.
func (s *Store) peek(ctx context.Context, q querier, key, suffix string) (r row, err error) {
	var done, live bool
	err = q.QueryRowContext(ctx, `SELECT fence, fingerprint, token, done, until > clock_timestamp(), result
		FROM `+s.table+` WHERE key = $1 AND forget_at > clock_timestamp()`+suffix, []byte(key)).
		Scan(&r.Fence, &r.Fingerprint, &r.token, &done, &live, &r.Result)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return row{Record: idempotency.Record{State: idempotency.Free}}, nil
	case err != nil:
		return row{}, err
	case done:
		r.State = idempotency.Done
	case live:
		r.State = idempotency.InFlight
	default:
		r.State = idempotency.Lapsed
	}
	return r, nil
}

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

// idleTimeout is d as a value for idle_in_transaction_session_timeout.
func idleTimeout(d time.Duration) string {
	return strconv.FormatInt(min(max(d.Milliseconds(), 1), math.MaxInt32), 10)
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

// sweep deletes expired rows if it is this call's turn, but none that others are
// looking at. If the table has partitions, it sweeps the same pages of each.
func (s *Store) sweep(ctx context.Context, db execer) error {
	n := s.calls.Add(1)
	if n%sweepEvery != 1 {
		return nil
	}
	_, err := db.ExecContext(ctx, `WITH pages AS MATERIALIZED (
			SELECT $1::bigint % (greatest(pg_relation_size($2::text::regclass), max(pg_relation_size(relid)))
				/ current_setting('block_size')::bigint / $3::bigint + 1) * $3::bigint AS first
			FROM pg_partition_tree($2::text::regclass)
		)
		DELETE FROM `+s.table+` WHERE key = ANY (ARRAY(
			SELECT key FROM `+s.table+`
			WHERE ctid >= (SELECT format('(%s,0)', first) FROM pages)::tid AND ctid < (SELECT format('(%s,0)', first + $3::bigint) FROM pages)::tid
				AND forget_at <= clock_timestamp() AND until <= clock_timestamp()
			FOR UPDATE SKIP LOCKED))`, int64(n/sweepEvery), s.table, sweepPages)
	return err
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

func (s *Store) within(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, readCommitted)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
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

type execer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

// auto runs each statement as a transaction of its own.
type auto struct{ s *Store }

func (a auto) ExecContext(ctx context.Context, query string, args ...any) (res sql.Result, err error) {
	if !a.s.strict.Load() {
		return a.s.db.ExecContext(ctx, query, args...)
	}
	err = a.s.within(ctx, func(tx *sql.Tx) (err error) {
		res, err = tx.ExecContext(ctx, query, args...)
		return err
	})
	return res, err
}

// complete stores the result. Storing it again is no error: the answer to the
// first try may have been lost.
func (s *Store) complete(ctx context.Context, db execer, key, token string, result []byte, ttl time.Duration) error {
	return one(db.ExecContext(ctx, `UPDATE `+s.table+` SET done = true, result = $3, until = `+after("$4")+`, forget_at = `+after("$4")+`
		WHERE key = $1 AND token = $2 AND (NOT done OR result = $3)`, []byte(key), token, result, ttl.Microseconds()))
}

// one returns ErrNotHolder if a statement that should change the key's row
// changed none.
func one(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n > 0 {
		return err
	}
	return idempotency.ErrNotHolder
}

// Extend implements [idempotency.Store].
func (s *Store) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	return wrap("extend", one(auto{s}.ExecContext(ctx, `UPDATE `+s.table+` SET until = t.t, forget_at = forget_at + (t.t - until)
		FROM (SELECT `+after("$3")+` AS t) AS t WHERE key = $1 AND token = $2 AND NOT done`, []byte(key), token, lease.Microseconds())))
}

// Complete implements [idempotency.Store].
func (s *Store) Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error {
	return wrap("complete", s.complete(ctx, auto{s}, key, token, result, ttl))
}

// Release implements [idempotency.Store].
func (s *Store) Release(ctx context.Context, key, token string) error {
	return wrap("release", one(auto{s}.ExecContext(ctx, `DELETE FROM `+s.table+` WHERE key = $1 AND token = $2 AND NOT done`, []byte(key), token)))
}

// Lookup implements [idempotency.Store].
func (s *Store) Lookup(ctx context.Context, key string) (idempotency.Record, error) {
	r, err := s.peek(ctx, s.db, key, "")
	if err == nil && r.State == idempotency.Free {
		// A transaction may hold the key without anyone seeing its row.
		err = s.within(ctx, func(tx *sql.Tx) (err error) {
			var free bool
			if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock($1)`, s.lockID(key)).Scan(&free); err != nil {
				return err
			}
			if !free {
				r.State = idempotency.InFlight
				return nil
			}
			r, err = s.peek(ctx, tx, key, "")
			return err
		})
	}
	if err != nil {
		return idempotency.Record{}, wrap("lookup", err)
	}
	return r.Record, nil
}

// Resolve implements [idempotency.Store].
func (s *Store) Resolve(ctx context.Context, key string, old idempotency.Record, result []byte) error {
	if old.State != idempotency.Done && old.State != idempotency.Lapsed {
		return idempotency.ErrNotHolder
	}
	const where = ` WHERE key = $1 AND fence = $2 AND done = $3 AND (done OR until <= clock_timestamp())
		AND result IS NOT DISTINCT FROM $4 AND forget_at > clock_timestamp()`
	args := []any{[]byte(key), int64(old.Fence), old.State == idempotency.Done, old.Result}
	if result == nil {
		return wrap("resolve", one(auto{s}.ExecContext(ctx, `DELETE FROM `+s.table+where, args...)))
	}
	return wrap("resolve", one(auto{s}.ExecContext(ctx, `UPDATE `+s.table+` SET done = true, result = $5, until = forget_at`+where,
		append(args, result)...)))
}
