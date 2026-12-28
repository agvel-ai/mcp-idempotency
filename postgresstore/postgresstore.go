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
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"regexp"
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
	return sqltx.Changed(db.ExecContext(ctx, `UPDATE `+s.table+` SET done = true, result = $3, until = `+after("$4")+`, forget_at = `+after("$4")+`
		WHERE key = $1 AND token = $2 AND (NOT done OR result = $3)`, []byte(key), token, result, ttl.Microseconds()))
}

// Extend implements [idempotency.Store].
func (s *Store) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	return wrap("extend", sqltx.Changed(auto{s}.ExecContext(ctx, `UPDATE `+s.table+` SET until = t.t, forget_at = forget_at + (t.t - until)
		FROM (SELECT `+after("$3")+` AS t) AS t WHERE key = $1 AND token = $2 AND NOT done`, []byte(key), token, lease.Microseconds())))
}

// Complete implements [idempotency.Store].
func (s *Store) Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error {
	return wrap("complete", s.complete(ctx, auto{s}, key, token, result, ttl))
}

// Release implements [idempotency.Store].
func (s *Store) Release(ctx context.Context, key, token string) error {
	return wrap("release", sqltx.Changed(auto{s}.ExecContext(ctx, `DELETE FROM `+s.table+` WHERE key = $1 AND token = $2 AND NOT done`, []byte(key), token)))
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
		return wrap("resolve", sqltx.Changed(auto{s}.ExecContext(ctx, `DELETE FROM `+s.table+where, args...)))
	}
	return wrap("resolve", sqltx.Changed(auto{s}.ExecContext(ctx, `UPDATE `+s.table+` SET done = true, result = $5, until = forget_at`+where,
		append(args, result)...)))
}
