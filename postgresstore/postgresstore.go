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
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/internal/sqltx"
)

// DefaultTable is the table used if [Options] names none.
const DefaultTable = "mcp_idempotency_keys"

// sweepLimit bounds how many expired rows one Acquire deletes, so the first
// call after a long pause does not pay for all of them.
const sweepLimit = 100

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
	table string // quoted
}

var _ idempotency.TxStore = (*Store)(nil)

// New returns a store that uses the table [Schema] creates. It does not create
// the table, and does not close db.
func New(db *sql.DB, opts Options) (*Store, error) {
	table, _, err := quote(opts.Table)
	if err != nil {
		return nil, err
	}
	return &Store{db: db, table: table}, nil
}

var identifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,49}(\.[A-Za-z_][A-Za-z0-9_]{0,49})?$`)

// quote returns the quoted table name and the quoted name of its index.
func quote(name string) (table, index string, err error) {
	if name == "" {
		name = DefaultTable
	}
	if !identifier.MatchString(name) {
		return "", "", fmt.Errorf("postgresstore: %q is not a plain table name", name)
	}
	parts := strings.Split(name, ".")
	return `"` + strings.Join(parts, `"."`) + `"`, `"` + parts[len(parts)-1] + `_forget_at"`, nil
}

// Schema returns the statements that create the table and its index if they do
// not exist, for a migration.
func Schema(opts Options) (string, error) {
	table, index, err := quote(opts.Table)
	if err != nil {
		return "", err
	}
	// The key is bytea because it holds bytes a client chose, and text cannot
	// hold a zero byte. Every claim inserts a new row, whose identity number is
	// the fence.
	return `CREATE TABLE IF NOT EXISTS ` + table + ` (
	key         bytea       PRIMARY KEY,
	fence       bigint      GENERATED ALWAYS AS IDENTITY,
	fingerprint text        NOT NULL,
	token       text        NOT NULL,
	done        boolean     NOT NULL DEFAULT false,
	until       timestamptz NOT NULL, -- lease end while held, replay end once done
	forget_at   timestamptz NOT NULL, -- when the row may be deleted
	result      bytea
);
CREATE INDEX IF NOT EXISTS ` + index + ` ON ` + table + ` (forget_at);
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

func micros(d time.Duration) int64 { return d.Microseconds() }

// after is an SQL expression for the database's time plus a number of
// microseconds.
func after(param string) string {
	return `clock_timestamp() + ` + param + `::bigint * interval '1 microsecond'`
}

func wrap(op string, err error) error {
	if err == nil || err == idempotency.ErrNotHolder {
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

// claim takes the key if it may. The transaction it runs in then holds the
// key's lock until it ends.
func (s *Store) claim(ctx context.Context, tx *sql.Tx, key, fingerprint string, lease, keep time.Duration) (idempotency.Record, error) {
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
	rec := idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint, Token: rand.Text()}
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
		[]byte(key), fingerprint, rec.Token, micros(lease), micros(lease)+micros(keep)).Scan(&rec.Fence, &rec.Now)
	return rec, err
}

// sweep deletes some expired rows. Rows that others are looking at can wait.
func (s *Store) sweep(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM `+s.table+` WHERE key IN (
		SELECT key FROM `+s.table+` WHERE forget_at <= clock_timestamp() LIMIT $1 FOR UPDATE SKIP LOCKED)`, sweepLimit)
	return err
}

// Acquire implements [idempotency.Store].
func (s *Store) Acquire(ctx context.Context, key, fingerprint string, lease, keep time.Duration) (rec idempotency.Record, err error) {
	err = s.within(ctx, func(tx *sql.Tx) error {
		rec, err = s.claim(ctx, tx, key, fingerprint, lease, keep)
		if err != nil || rec.State != idempotency.Acquired {
			return err
		}
		return s.sweep(ctx, tx)
	})
	if err != nil && rec.State == idempotency.Acquired {
		// The claim may be committed, and only the answer lost.
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
		defer cancel()
		held := false
		look := func(_ *sql.Tx, r row) error {
			held = r.token == rec.Token
			return nil
		}
		// What lost the answer may take a moment to pass.
		sErr := s.settled(sctx, key, look)
		for pause := 20 * time.Millisecond; sErr != nil && sctx.Err() == nil; pause *= 2 {
			time.Sleep(pause)
			sErr = s.settled(sctx, key, look)
		}
		switch {
		case sErr != nil:
			err = fmt.Errorf("%w; finding out if the key is held: %w", err, sErr)
		case held:
			return rec, nil
		}
	}
	if err != nil {
		return idempotency.Record{}, wrap("acquire", err)
	}
	return rec, nil
}

// settleTimeout bounds how long Acquire takes to find out what became of a
// commit without an answer.
const settleTimeout = 5 * time.Second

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
	rec, err := s.claim(ctx, tx, key, fingerprint, 0, keep)
	if err == nil && rec.State == idempotency.Acquired {
		_, err = tx.ExecContext(ctx, `SELECT set_config('idle_in_transaction_session_timeout', $1, true)`,
			strconv.FormatInt(min(max(lease.Milliseconds(), 1), math.MaxInt32), 10))
		if err == nil {
			err = c.Mark(ctx)
		}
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

// complete stores the result. Storing it again is no error: the answer to the
// first try may have been lost.
func (s *Store) complete(ctx context.Context, db execer, key, token string, result []byte, ttl time.Duration) error {
	return one(db.ExecContext(ctx, `UPDATE `+s.table+` SET done = true, result = $3, until = `+after("$4")+`, forget_at = `+after("$4")+`
		WHERE key = $1 AND token = $2 AND (NOT done OR result = $3)`, []byte(key), token, result, micros(ttl)))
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
	return wrap("extend", one(s.db.ExecContext(ctx, `UPDATE `+s.table+` SET until = t.t, forget_at = forget_at + (t.t - until)
		FROM (SELECT `+after("$3")+` AS t) AS t WHERE key = $1 AND token = $2 AND NOT done`, []byte(key), token, micros(lease))))
}

// Complete implements [idempotency.Store].
func (s *Store) Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error {
	return wrap("complete", s.complete(ctx, s.db, key, token, result, ttl))
}

// Release implements [idempotency.Store].
func (s *Store) Release(ctx context.Context, key, token string) error {
	return wrap("release", one(s.db.ExecContext(ctx, `DELETE FROM `+s.table+` WHERE key = $1 AND token = $2 AND NOT done`, []byte(key), token)))
}

// Lookup implements [idempotency.Store].
func (s *Store) Lookup(ctx context.Context, key string) (idempotency.Record, error) {
	r, err := s.peek(ctx, s.db, key, "")
	if err == nil && r.State == idempotency.Free {
		// A transaction may hold the key without anyone seeing its row.
		err = s.within(ctx, func(tx *sql.Tx) error {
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
		return wrap("resolve", one(s.db.ExecContext(ctx, `DELETE FROM `+s.table+where, args...)))
	}
	return wrap("resolve", one(s.db.ExecContext(ctx, `UPDATE `+s.table+` SET done = true, result = $5, until = forget_at`+where,
		append(args, result)...)))
}
