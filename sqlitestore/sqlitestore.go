// Package sqlitestore is an [idempotency.Store] in a SQLite file, so keys
// survive a crash or a restart of the server.
//
// Several processes on one machine may share the file. SQLite's locks do not
// work reliably on a network file system, so replicas on different machines
// need a store on a database server instead.
//
// The driver is modernc.org/sqlite, which needs no cgo.
package sqlitestore

import (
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
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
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
	// LapsedRetention is how long a key whose holder vanished is kept
	// after its lease lapsed, so a late retry still learns that the
	// outcome is unknown instead of running again. Zero means 24 hours.
	// Set it before the store is used.
	LapsedRetention time.Duration

	db *sql.DB
}

var _ idempotency.Store = (*Store)(nil)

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
	return &Store{db: db}, nil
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
func (s *Store) Close() error { return s.db.Close() }

// Acquire implements [idempotency.Store].
func (s *Store) Acquire(ctx context.Context, key, fingerprint string, lease time.Duration) (idempotency.Record, error) {
	rec, err := s.acquire(ctx, []byte(key), fingerprint, lease)
	if err != nil {
		return idempotency.Record{}, fmt.Errorf("sqlitestore: acquire: %w", err)
	}
	return rec, nil
}

func (s *Store) acquire(ctx context.Context, key []byte, fingerprint string, lease time.Duration) (rec idempotency.Record, err error) {
	// Look first without the write lock, so that callers waiting for a key
	// do not hold up the call they wait for.
	rec, err = lookup(ctx, s.db, key, fingerprint, time.Now())
	if err != nil || rec.State != idempotency.Acquired {
		return rec, err
	}
	err = s.write(ctx, func(tx *sql.Tx, now time.Time) error {
		rec, err = lookup(ctx, tx, key, fingerprint, now)
		if err != nil || rec.State != idempotency.Acquired {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM idempotency_keys WHERE key = ?`, key); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx,
			`DELETE FROM idempotency_keys WHERE fence IN (SELECT fence FROM idempotency_keys WHERE forget_at <= ? LIMIT ?)`,
			now.UnixMicro(), sweepLimit); err != nil {
			return err
		}
		rec.Token = rand.Text()
		end := now.Add(lease)
		res, err := tx.ExecContext(ctx,
			`INSERT INTO idempotency_keys (key, fingerprint, token, until, forget_at) VALUES (?, ?, ?, ?, ?)`,
			key, fingerprint, rec.Token, end.UnixMicro(), s.forgetAt(end))
		if err != nil {
			return err
		}
		fence, err := res.LastInsertId()
		rec.Fence = uint64(fence)
		return err
	})
	return rec, err
}

// lookup reports what a caller of Acquire is due: the stored state, or
// Acquired, without a token or fence, if it may take the key.
func lookup(ctx context.Context, q interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, key []byte, fingerprint string, now time.Time) (idempotency.Record, error) {
	var (
		stored string
		done   bool
		until  int64
		result []byte
	)
	err := q.QueryRowContext(ctx,
		`SELECT fingerprint, done, until, result FROM idempotency_keys WHERE key = ? AND forget_at > ?`,
		key, now.UnixMicro()).Scan(&stored, &done, &until, &result)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint}, nil
	case err != nil:
		return idempotency.Record{}, err
	case done:
		return idempotency.Record{State: idempotency.Done, Fingerprint: stored, Result: result}, nil
	case now.UnixMicro() < until || stored != fingerprint:
		// Live, or lapsed but for another call: only a retry of the same
		// call may take a lapsed key over.
		return idempotency.Record{State: idempotency.InFlight, Fingerprint: stored}, nil
	}
	return idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint, TakenOver: true}, nil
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

// forgetAt is when a key held under a lease that ends at end may be dropped.
func (s *Store) forgetAt(end time.Time) int64 {
	keep := s.LapsedRetention
	if keep <= 0 {
		keep = 24 * time.Hour
	}
	return end.Add(keep).UnixMicro()
}

// Extend implements [idempotency.Store].
func (s *Store) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	return s.asHolder(ctx, "extend", key, token, func(now time.Time) (string, []any) {
		end := now.Add(lease)
		return `UPDATE idempotency_keys SET until = ?, forget_at = ?`, []any{end.UnixMicro(), s.forgetAt(end)}
	})
}

// Complete implements [idempotency.Store].
func (s *Store) Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error {
	return s.asHolder(ctx, "complete", key, token, func(now time.Time) (string, []any) {
		end := now.Add(ttl).UnixMicro()
		return `UPDATE idempotency_keys SET done = 1, result = ?, until = ?, forget_at = ?`, []any{result, end, end}
	})
}

// Release implements [idempotency.Store].
func (s *Store) Release(ctx context.Context, key, token string) error {
	return s.asHolder(ctx, "release", key, token, func(time.Time) (string, []any) {
		return `DELETE FROM idempotency_keys`, nil
	})
}

// asHolder runs the statement on the key's row, which must still be held
// under token.
func (s *Store) asHolder(ctx context.Context, op, key, token string, stmt func(now time.Time) (string, []any)) error {
	err := s.write(ctx, func(tx *sql.Tx, now time.Time) error {
		query, args := stmt(now)
		res, err := tx.ExecContext(ctx, query+` WHERE key = ? AND token = ? AND done = 0`, append(args, []byte(key), token)...)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n > 0 {
			return err
		}
		return idempotency.ErrNotHolder
	})
	if err != nil && err != idempotency.ErrNotHolder {
		return fmt.Errorf("sqlitestore: %s: %w", op, err)
	}
	return err
}
