// Package sqlitestore is an [idempotency.Store] in a SQLite file, so keys
// survive a crash or a restart of the server.
//
// Several processes on one machine may share the file. SQLite's locks do not
// work reliably on a network file system, so replicas on different machines
// need a store on a database server instead.
//
// A [idempotency.Transactional] tool keeps its tables in the same file. SQLite
// has one writer at a time, so while such a tool runs, no other call can start
// or finish: keep these tools short.
//
// The driver is modernc.org/sqlite, which needs no cgo.
package sqlitestore

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/internal/sqltx"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// Times are Unix microseconds. AUTOINCREMENT never reuses a number, even
// after its row is deleted, which is what makes the row id a fence. The key
// is a BLOB because it holds bytes a client chose, and SQLite does not define
// how text with a NUL in it compares.
const schema = `
CREATE TABLE IF NOT EXISTS idempotency_keys (
	fence       INTEGER PRIMARY KEY AUTOINCREMENT,
	key         BLOB    NOT NULL UNIQUE,
	fingerprint TEXT    NOT NULL,
	token       TEXT    NOT NULL,
	done        INTEGER NOT NULL DEFAULT 0,
	until       INTEGER NOT NULL, -- lease end while held, replay end once done
	forget_at   INTEGER NOT NULL, -- when the row may be deleted
	result      BLOB
);
CREATE INDEX IF NOT EXISTS idempotency_keys_forget_at ON idempotency_keys (forget_at);`

// sweepLimit bounds how many expired rows one Acquire deletes, so the first
// call after a long pause does not pay for all of them.
const sweepLimit = 100

// busyTimeout is how long to wait for another process to let go of the file.
const busyTimeout = 5 * time.Second

// Store is an [idempotency.Store] in a SQLite file. Create one with [Open].
type Store struct {
	db *sql.DB
	// read is for lookups, which in WAL mode do not wait for the writer.
	read *sql.DB
}

var _ idempotency.TxStore = (*Store)(nil)

// Open opens the store at path, creating the file, readable only by its
// owner, if it does not exist. Every commit is synced to disk before a call
// runs or its result is returned.
func Open(path string) (*Store, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: %w", err)
	}
	// Stored results can hold private data, and SQLite would create the file
	// readable by everyone. O_EXCL matters: closing a second descriptor on a
	// file SQLite already has open would drop its locks.
	f, err := os.OpenFile(abs, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	switch {
	case err == nil:
		f.Close()
	case errors.Is(err, fs.ErrExist):
		// A link to nothing also exists, and SQLite would create its target
		// readable by everyone.
		_, err = os.Stat(abs)
	}
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: %w", err)
	}
	db, err := sql.Open("sqlite", dsn(abs))
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: %w", err)
	}
	// SQLite allows one writer at a time. Queueing here is fair and ends with
	// the caller's context; queueing on SQLite's lock does neither.
	db.SetMaxOpenConns(1)
	if err := initSchema(db); err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlitestore: open %s: %w", path, err)
	}
	read, err := sql.Open("sqlite", dsn(abs)+"&_pragma=query_only(1)")
	if err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlitestore: %w", err)
	}
	read.SetMaxOpenConns(4)
	return &Store{db: db, read: read}, nil
}

// initSchema creates the table. SQLite does not apply busy_timeout to the
// switch to WAL mode, so of several processes that open a new file at once,
// some are told it is locked and have to ask again.
func initSchema(db *sql.DB) error {
	for deadline := time.Now().Add(busyTimeout); ; time.Sleep(10 * time.Millisecond) {
		_, err := db.Exec(schema)
		if se, ok := errors.AsType[*sqlite.Error](err); !ok || se.Code()&0xff != sqlite3.SQLITE_BUSY || time.Now().After(deadline) {
			return err
		}
	}
}

func dsn(abs string) string {
	p := filepath.ToSlash(abs)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p // C:/dir becomes /C:/dir
	}
	q := url.Values{
		"_txlock": {"immediate"}, // take the write lock before reading a key
		"_pragma": {
			fmt.Sprintf("busy_timeout(%d)", busyTimeout.Milliseconds()),
			"journal_mode(WAL)",
			"synchronous(FULL)", // sync every commit, not only checkpoints
			"fullfsync(1)",      // on macOS, past the drive's own cache
		},
	}
	return (&url.URL{Scheme: "file", Path: p, RawQuery: q.Encode()}).String()
}

// Close closes the file. Keys stay in it.
func (s *Store) Close() error { return errors.Join(s.read.Close(), s.db.Close()) }

// DB returns the store's own connection to the file, for creating the tables of
// Transactional tools. There is only one: a call that needs it waits for as
// long as the caller keeps it.
func (s *Store) DB() *sql.DB { return s.db }

// Acquire implements [idempotency.Store].
func (s *Store) Acquire(ctx context.Context, key, fingerprint string, lease, keep time.Duration) (idempotency.Record, error) {
	// Look first without the write lock, so that callers waiting for a key
	// do not hold up the call they wait for.
	rec, err := lookup(ctx, s.read, []byte(key), fingerprint, time.Now())
	if err == nil && rec.State == idempotency.Acquired {
		err = s.write(ctx, func(tx *sql.Tx, now time.Time) error {
			rec, err = claim(ctx, tx, []byte(key), fingerprint, now, lease, keep)
			return err
		})
	}
	if err != nil {
		return idempotency.Record{}, fmt.Errorf("sqlitestore: acquire: %w", err)
	}
	return rec, nil
}

// claim takes the key if it may, inside a transaction that holds the write
// lock.
func claim(ctx context.Context, tx *sql.Tx, key []byte, fingerprint string, now time.Time, lease, keep time.Duration) (idempotency.Record, error) {
	rec, err := lookup(ctx, tx, key, fingerprint, now)
	if err != nil || rec.State != idempotency.Acquired {
		return rec, err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM idempotency_keys WHERE key = ?`, key); err != nil {
		return rec, err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM idempotency_keys WHERE fence IN (SELECT fence FROM idempotency_keys WHERE forget_at <= ? LIMIT ?)`,
		now.UnixMicro(), sweepLimit); err != nil {
		return rec, err
	}
	rec.Token, rec.Now = rand.Text(), now
	end := now.Add(lease)
	res, err := tx.ExecContext(ctx,
		`INSERT INTO idempotency_keys (key, fingerprint, token, until, forget_at) VALUES (?, ?, ?, ?, ?)`,
		key, fingerprint, rec.Token, end.UnixMicro(), end.Add(keep).UnixMicro())
	if err != nil {
		return rec, err
	}
	fence, err := res.LastInsertId()
	rec.Fence = uint64(fence)
	return rec, err
}

// Begin implements [idempotency.TxStore].
func (s *Store) Begin(ctx context.Context, key, fingerprint string, _, keep time.Duration) (idempotency.Record, idempotency.Tx, error) {
	rec, err := lookup(ctx, s.read, []byte(key), fingerprint, time.Now())
	if err != nil || rec.State != idempotency.Acquired {
		return rec, nil, wrap("begin", err)
	}
	rec, tx, err := s.begin(ctx, key, fingerprint, keep)
	if tx == nil {
		return rec, nil, wrap("begin", err)
	}
	return rec, tx, nil
}

func (s *Store) begin(ctx context.Context, key, fingerprint string, keep time.Duration) (rec idempotency.Record, _ *sqltx.Claim, err error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return rec, nil, err
	}
	g, err := watch(conn)
	if err != nil {
		conn.Close()
		return rec, nil, err
	}
	tx, cancel, err := sqltx.Begin(ctx, conn, nil)
	if err != nil {
		g.stop()
		conn.Close()
		return rec, nil, err
	}
	c := &sqltx.Claim{Tx: tx, End: sync.OnceFunc(func() { cancel(); g.stop(); conn.Close() })}
	// The claim is a hold that has lapsed already. Nobody sees it, unless the
	// tool commits on its own: then the key is found abandoned, not free.
	rec, err = claim(ctx, tx, []byte(key), fingerprint, time.Now(), 0, keep)
	if err == nil && rec.State == idempotency.Acquired {
		err = c.Mark(ctx)
	}
	if err != nil || rec.State != idempotency.Acquired {
		c.Rollback()
		return rec, nil, err
	}
	c.Save = func(ctx context.Context, result []byte) error {
		return complete(ctx, tx, time.Now(), key, rec.Token, result, keep)
	}
	c.Settle = func(ctx context.Context, result []byte) (bool, error) {
		err := s.Complete(ctx, key, rec.Token, result, keep)
		if err != idempotency.ErrNotHolder {
			return err == nil, err
		}
		var done bool
		err = s.read.QueryRowContext(ctx, `SELECT done FROM idempotency_keys WHERE key = ? AND token = ?`, []byte(key), rec.Token).Scan(&done)
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return done, err
	}
	return rec, c, nil
}

// guard stops a tool from writing outside its transaction by accident. When a
// statement is interrupted or the disk is full, SQLite may roll back the whole
// transaction on its own. A tool that carries on regardless would then commit
// each further statement by itself, without the record of its call.
type guard struct {
	conn       *sql.Conn
	rolledBack atomic.Bool
}

func watch(conn *sql.Conn) (*guard, error) {
	g := &guard{conn: conn}
	return g, g.hooks(
		func() int32 {
			if g.rolledBack.Load() {
				return 1 // turns the commit into a rollback
			}
			return 0
		},
		func() { g.rolledBack.Store(true) })
}

func (g *guard) stop() { g.hooks(nil, nil) }

func (g *guard) hooks(commit sqlite.CommitHookFn, rollback sqlite.RollbackHookFn) error {
	return g.conn.Raw(func(dc any) error {
		h, ok := dc.(sqlite.HookRegisterer)
		if !ok {
			return errors.New("the SQLite driver has no commit hooks")
		}
		h.RegisterCommitHook(commit)
		h.RegisterRollbackHook(rollback)
		return nil
	})
}

// Lookup implements [idempotency.Store].
func (s *Store) Lookup(ctx context.Context, key string) (idempotency.Record, error) {
	rec, err := peek(ctx, s.read, []byte(key), time.Now())
	if err == nil && rec.State == idempotency.Free {
		// A transaction may hold the key without anyone seeing it. There is
		// none while this one has the write lock.
		err = s.write(ctx, func(tx *sql.Tx, now time.Time) error {
			rec, err = peek(ctx, tx, []byte(key), now)
			return err
		})
	}
	return rec, wrap("lookup", err)
}

func wrap(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("sqlitestore: %s: %w", op, err)
}

type querier interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// peek reports the stored state of a key.
func peek(ctx context.Context, q querier, key []byte, now time.Time) (rec idempotency.Record, err error) {
	var (
		done  bool
		until int64
	)
	err = q.QueryRowContext(ctx,
		`SELECT fence, fingerprint, done, until, result FROM idempotency_keys WHERE key = ? AND forget_at > ?`,
		key, now.UnixMicro()).Scan(&rec.Fence, &rec.Fingerprint, &done, &until, &rec.Result)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return idempotency.Record{State: idempotency.Free}, nil
	case err != nil:
		return idempotency.Record{}, err
	case done:
		rec.State = idempotency.Done
	case now.UnixMicro() < until:
		rec.State = idempotency.InFlight
	default:
		rec.State = idempotency.Lapsed
	}
	return rec, nil
}

// lookup reports what a caller of Acquire is due: the stored state, or
// Acquired, without a token or fence, if it may take the key.
func lookup(ctx context.Context, q querier, key []byte, fingerprint string, now time.Time) (idempotency.Record, error) {
	rec, err := peek(ctx, q, key, now)
	switch {
	case err != nil:
		return rec, err
	case rec.State == idempotency.Free:
		return idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint}, nil
	case rec.State == idempotency.Lapsed && rec.Fingerprint == fingerprint:
		return idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint, TakenOver: true, Vanished: rec.Fence}, nil
	}
	return rec, nil // Lapsed: only a retry of the same call may take the key over
}

// write runs fn in a transaction that holds the write lock. Waiting for the
// lock can take a while, so now is read once it is held. An error means that
// nothing was stored, even if ctx ended during the commit.
func (s *Store) write(ctx context.Context, fn func(tx *sql.Tx, now time.Time) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx, time.Now()); err != nil {
		return err
	}
	return tx.Commit()
}

// Extend implements [idempotency.Store].
func (s *Store) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	return s.asHolder(ctx, "extend", func(tx *sql.Tx, now time.Time) error {
		end := now.Add(lease).UnixMicro()
		return one(tx.ExecContext(ctx, `UPDATE idempotency_keys SET until = ?, forget_at = forget_at + ? - until WHERE key = ? AND token = ? AND done = 0`,
			end, end, []byte(key), token))
	})
}

// Complete implements [idempotency.Store].
func (s *Store) Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error {
	return s.asHolder(ctx, "complete", func(tx *sql.Tx, now time.Time) error {
		return complete(ctx, tx, now, key, token, result, ttl)
	})
}

func complete(ctx context.Context, tx *sql.Tx, now time.Time, key, token string, result []byte, ttl time.Duration) error {
	end := now.Add(ttl).UnixMicro()
	return one(tx.ExecContext(ctx, `UPDATE idempotency_keys SET done = 1, result = ?, until = ?, forget_at = ? WHERE key = ? AND token = ? AND done = 0`,
		result, end, end, []byte(key), token))
}

// Release implements [idempotency.Store].
func (s *Store) Release(ctx context.Context, key, token string) error {
	return s.asHolder(ctx, "release", func(tx *sql.Tx, _ time.Time) error {
		return one(tx.ExecContext(ctx, `DELETE FROM idempotency_keys WHERE key = ? AND token = ? AND done = 0`, []byte(key), token))
	})
}

// Resolve implements [idempotency.Store].
func (s *Store) Resolve(ctx context.Context, key string, old idempotency.Record, result []byte) error {
	return s.asHolder(ctx, "resolve", func(tx *sql.Tx, now time.Time) error {
		rec, err := peek(ctx, tx, []byte(key), now)
		switch {
		case err != nil:
			return err
		case rec.State != old.State || rec.Fence != old.Fence || !bytes.Equal(rec.Result, old.Result),
			rec.State != idempotency.Done && rec.State != idempotency.Lapsed:
			return idempotency.ErrNotHolder
		case result == nil:
			return one(tx.ExecContext(ctx, `DELETE FROM idempotency_keys WHERE fence = ?`, int64(rec.Fence)))
		}
		return one(tx.ExecContext(ctx, `UPDATE idempotency_keys SET done = 1, result = ?, until = forget_at WHERE fence = ?`,
			result, int64(rec.Fence)))
	})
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

func (s *Store) asHolder(ctx context.Context, op string, fn func(tx *sql.Tx, now time.Time) error) error {
	err := s.write(ctx, fn)
	if err == idempotency.ErrNotHolder {
		return err
	}
	return wrap(op, err)
}
