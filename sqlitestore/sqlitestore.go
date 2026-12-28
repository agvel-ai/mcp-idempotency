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
);`

// One claim in sweepEvery looks for expired rows among the next sweepRows, and starts
// over at the end of the table. An index on forget_at would find them at once, but
// every call would have to keep it up to date, twice.
const (
	sweepEvery = 32
	sweepRows  = 128
)

// busyTimeout is how long to wait for another process to let go of the file.
const busyTimeout = 5 * time.Second

// The statements of an ordinary call, which are prepared once.
const (
	peekSQL     = `SELECT fence, fingerprint, done, until, result FROM idempotency_keys WHERE key = ? AND forget_at > ?`
	insertSQL   = `INSERT INTO idempotency_keys (key, fingerprint, token, until, forget_at) VALUES (?, ?, ?, ?, ?) ON CONFLICT (key) DO NOTHING`
	deleteSQL   = `DELETE FROM idempotency_keys WHERE key = ?`
	nextSQL     = `SELECT count(*), coalesce(max(fence), 0) FROM (SELECT fence FROM idempotency_keys WHERE fence > ? ORDER BY fence LIMIT ?)`
	sweepSQL    = `DELETE FROM idempotency_keys WHERE fence > ? AND fence <= ? AND forget_at <= ?`
	extendSQL   = `UPDATE idempotency_keys SET until = ?, forget_at = forget_at + ? - until WHERE key = ? AND token = ? AND done = 0`
	completeSQL = `UPDATE idempotency_keys SET done = 1, result = ?, until = ?, forget_at = ? WHERE key = ? AND token = ? AND done = 0`
	releaseSQL  = `DELETE FROM idempotency_keys WHERE key = ? AND token = ? AND done = 0`
)

// Store is an [idempotency.Store] in a SQLite file. Create one with [Open].
type Store struct {
	db     *sql.DB
	stmts  map[string]*sql.Stmt // of db
	read   *readers
	writer *writer
	log    *wal
	calls  atomic.Uint64 // counts towards sweepEvery
	swept  atomic.Int64  // the fence up to which sweep has looked
}

var _ idempotency.TxStore = (*Store)(nil)

// Open opens the store at path, creating the file, readable only by its
// owner, if it does not exist. Every commit is synced to disk before a call
// runs or its result is returned. A program that reads the file by itself may see
// a commit a moment earlier.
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
	s := &Store{db: db, stmts: map[string]*sql.Stmt{}}
	if err := s.prepare(abs); err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlitestore: open %s: %w", path, err)
	}
	return s, nil
}

func (s *Store) prepare(abs string) error {
	for _, query := range []string{peekSQL, insertSQL, deleteSQL, nextSQL, sweepSQL, extendSQL, completeSQL, releaseSQL} {
		stmt, err := s.db.Prepare(query)
		if err != nil {
			return err
		}
		s.stmts[query] = stmt
	}
	// SQLite follows links, and puts the log next to the file they lead to.
	var file string
	if err := s.db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&file); err != nil {
		return err
	}
	s.log = newWAL(file + "-wal")
	if _, err := os.Stat(s.log.path); err != nil {
		return err
	}
	read, err := sql.Open("sqlite", dsn(abs)+"&_pragma=query_only(1)")
	if err != nil {
		return err
	}
	s.read = newReaders(read, s.log)
	s.writer = newWriter(s.db)
	return nil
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
			"synchronous(NORMAL)", // sync checkpoints; the store syncs commits, see wal
			"fullfsync(1)",        // on macOS, past the drive's own cache
		},
	}
	return (&url.URL{Scheme: "file", Path: p, RawQuery: q.Encode()}).String()
}

// Close closes the file. Keys stay in it.
func (s *Store) Close() error {
	s.writer.close()
	s.log.Stop(nil, s.log.file.close) // those who have written can still wait for a sync
	return errors.Join(s.read.close(), s.db.Close())
}

// DB returns the store's own connection to the file, for creating the tables of
// Transactional tools. There is only one: a call that needs it waits for as
// long as the caller keeps it.
func (s *Store) DB() *sql.DB { return s.db }

// Acquire implements [idempotency.Store].
func (s *Store) Acquire(ctx context.Context, key, fingerprint string, lease, keep time.Duration) (idempotency.Record, error) {
	// Look first without the write lock, so that callers waiting for a key
	// do not hold up the call they wait for.
	rec, err := s.read.peek(ctx, []byte(key))
	rec = due(rec, fingerprint)
	if err == nil && rec.State == idempotency.Acquired {
		err = s.write(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) (err error) {
			rec, err = s.claim(ctx, tx, []byte(key), fingerprint, now, lease, keep)
			return err
		})
		if err == nil && (rec.State == idempotency.Acquired || rec.State == idempotency.Done) {
			err = s.log.Wait()
		}
	}
	if err != nil {
		return idempotency.Record{}, fmt.Errorf("sqlitestore: acquire: %w", err)
	}
	return rec, nil
}

// claim takes the key if it may, inside a transaction that holds the write
// lock.
func (s *Store) claim(ctx context.Context, tx *sql.Tx, key []byte, fingerprint string, now time.Time, lease, keep time.Duration) (idempotency.Record, error) {
	rec := idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint, Token: rand.Text(), Now: now}
	insert := func() (free bool, err error) {
		end := now.Add(lease)
		res, err := tx.StmtContext(ctx, s.stmts[insertSQL]).ExecContext(ctx,
			key, fingerprint, rec.Token, end.UnixMicro(), end.Add(keep).UnixMicro())
		if err != nil {
			return false, err
		}
		if n, err := res.RowsAffected(); err != nil || n == 0 {
			return false, err
		}
		fence, err := res.LastInsertId()
		rec.Fence = uint64(fence)
		return true, err
	}
	free, err := insert()
	if err == nil && !free {
		old, err := s.peekTx(ctx, tx, key, now)
		if err != nil {
			return old, err
		}
		if old = due(old, fingerprint); old.State != idempotency.Acquired {
			return old, nil
		}
		rec.TakenOver, rec.Vanished = old.TakenOver, old.Vanished
		if _, err := tx.StmtContext(ctx, s.stmts[deleteSQL]).ExecContext(ctx, key); err != nil {
			return rec, err
		}
		if _, err := insert(); err != nil {
			return rec, err
		}
	}
	if err == nil && s.calls.Add(1)%sweepEvery == 1 {
		err = s.sweep(ctx, tx, now)
	}
	return rec, err
}

// sweep deletes the expired rows among the next sweepRows.
func (s *Store) sweep(ctx context.Context, tx *sql.Tx, now time.Time) error {
	from := s.swept.Load()
	var n, to int64
	if err := tx.StmtContext(ctx, s.stmts[nextSQL]).QueryRowContext(ctx, from, sweepRows).Scan(&n, &to); err != nil {
		return err
	}
	if n < sweepRows {
		s.swept.Store(0)
	} else {
		s.swept.Store(to)
	}
	if n == 0 {
		return nil
	}
	_, err := tx.StmtContext(ctx, s.stmts[sweepSQL]).ExecContext(ctx, from, to, now.UnixMicro())
	return err
}

// Begin implements [idempotency.TxStore].
func (s *Store) Begin(ctx context.Context, key, fingerprint string, _, keep time.Duration) (idempotency.Record, idempotency.Tx, error) {
	rec, err := s.read.peek(ctx, []byte(key))
	rec = due(rec, fingerprint)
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
	if err := s.log.Failed(); err != nil {
		return rec, nil, err
	}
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
	c := &sqltx.Claim{Tx: tx, Sync: s.log.Wait, End: sync.OnceFunc(func() { cancel(); g.stop(); conn.Close() })}
	// The claim is a hold that has lapsed already. Nobody sees it, unless the
	// tool commits on its own: then the key is found abandoned, not free.
	rec, err = s.claim(ctx, tx, []byte(key), fingerprint, time.Now(), 0, keep)
	if err == nil && rec.State == idempotency.Acquired {
		err = c.Mark(ctx)
	}
	if err != nil || rec.State != idempotency.Acquired {
		c.Rollback()
		if err == nil && rec.State == idempotency.Done {
			err = s.log.Wait() // the call that is done may still be waiting for it
		}
		return rec, nil, err
	}
	c.Save = func(ctx context.Context, result []byte) error {
		return s.complete(ctx, tx, time.Now(), key, rec.Token, result, keep)
	}
	c.Settle = func(ctx context.Context, result []byte) (bool, error) {
		err := s.Complete(ctx, key, rec.Token, result, keep)
		if !errors.Is(err, idempotency.ErrNotHolder) {
			return err == nil, err
		}
		var done bool
		err = s.db.QueryRowContext(ctx, `SELECT done FROM idempotency_keys WHERE key = ? AND token = ?`, []byte(key), rec.Token).Scan(&done)
		switch {
		case errors.Is(err, sql.ErrNoRows):
			return false, nil
		case done:
			err = s.log.Wait()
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
	rec, err := s.read.peek(ctx, []byte(key))
	if err == nil && rec.State == idempotency.Free {
		// A transaction may hold the key without anyone seeing it. There is
		// none while this one has the write lock.
		err = s.write(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) (err error) {
			rec, err = s.peekTx(ctx, tx, []byte(key), now)
			return err
		})
		if err == nil && rec.State == idempotency.Done {
			err = s.log.Wait()
		}
	}
	return rec, wrap("lookup", err)
}

func wrap(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("sqlitestore: %s: %w", op, err)
}

func (s *Store) peekTx(ctx context.Context, tx *sql.Tx, key []byte, now time.Time) (idempotency.Record, error) {
	return scan(tx.StmtContext(ctx, s.stmts[peekSQL]).QueryRowContext(ctx, key, now.UnixMicro()), now)
}

// scan reads the stored state of a key from the answer to peekSQL.
func scan(row *sql.Row, now time.Time) (rec idempotency.Record, err error) {
	var (
		done  bool
		until int64
	)
	err = row.Scan(&rec.Fence, &rec.Fingerprint, &done, &until, &rec.Result)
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

// due returns what a caller of Acquire is due: the stored state, or Acquired,
// without a token or fence, if it may take the key.
func due(rec idempotency.Record, fingerprint string) idempotency.Record {
	switch {
	case rec.State == idempotency.Free:
		return idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint}
	case rec.State == idempotency.Lapsed && rec.Fingerprint == fingerprint:
		return idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint, TakenOver: true, Vanished: rec.Fence}
	}
	return rec // Lapsed: only a retry of the same call may take the key over
}

// write makes a change while holding the write lock. An error means that nothing
// was stored, even if ctx ended in the meantime. If none is returned, the change
// is there for all to see, but not yet sure to last.
func (s *Store) write(ctx context.Context, do change) error {
	if err := s.log.Failed(); err != nil {
		return err
	}
	return s.writer.do(ctx, do)
}

// Extend implements [idempotency.Store]. It does not wait for the disk: if the power
// goes, so does the call that holds the key.
func (s *Store) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	return asHolder("extend", s.write(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) error {
		end := now.Add(lease).UnixMicro()
		return one(tx.StmtContext(ctx, s.stmts[extendSQL]).ExecContext(ctx, end, end, []byte(key), token))
	}))
}

// Complete implements [idempotency.Store].
func (s *Store) Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error {
	return asHolder("complete", s.settle(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) error {
		return s.complete(ctx, tx, now, key, token, result, ttl)
	}))
}

func (s *Store) complete(ctx context.Context, tx *sql.Tx, now time.Time, key, token string, result []byte, ttl time.Duration) error {
	end := now.Add(ttl).UnixMicro()
	return one(tx.StmtContext(ctx, s.stmts[completeSQL]).ExecContext(ctx, result, end, end, []byte(key), token))
}

// Release implements [idempotency.Store].
func (s *Store) Release(ctx context.Context, key, token string) error {
	return asHolder("release", s.settle(ctx, func(ctx context.Context, tx *sql.Tx, _ time.Time) error {
		return one(tx.StmtContext(ctx, s.stmts[releaseSQL]).ExecContext(ctx, []byte(key), token))
	}))
}

// Resolve implements [idempotency.Store].
func (s *Store) Resolve(ctx context.Context, key string, old idempotency.Record, result []byte) error {
	return asHolder("resolve", s.settle(ctx, func(ctx context.Context, tx *sql.Tx, now time.Time) error {
		rec, err := s.peekTx(ctx, tx, []byte(key), now)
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
	}))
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

// settle is write, but the change is sure to last once it returns nil.
func (s *Store) settle(ctx context.Context, do change) error {
	if err := s.write(ctx, do); err != nil {
		return err
	}
	return s.log.Wait()
}

func asHolder(op string, err error) error {
	if errors.Is(err, idempotency.ErrNotHolder) {
		return err
	}
	return wrap(op, err)
}
