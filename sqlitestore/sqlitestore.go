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
	_ "modernc.org/sqlite"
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
	case !errors.Is(err, fs.ErrExist):
		return nil, fmt.Errorf("sqlitestore: %w", err)
	}
	db, err := sql.Open("sqlite", dsn(abs))
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: %w", err)
	}
	// SQLite allows one writer at a time. Queueing here is fair and ends with
	// the caller's context; queueing on SQLite's lock does neither.
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("sqlitestore: open %s: %w", path, err)
	}
	return &Store{db: db}, nil
}

func dsn(abs string) string {
	p := filepath.ToSlash(abs)
	if !strings.HasPrefix(p, "/") {
		p = "/" + p // C:/dir becomes /C:/dir
	}
	q := url.Values{
		"_txlock": {"immediate"}, // take the write lock before reading a key
		"_pragma": {
			"busy_timeout(5000)",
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return rec, err
	}
	defer tx.Rollback()

	now := time.Now() // after the write lock, which may have taken a while
	var (
		stored string
		done   bool
		until  int64
		result []byte
	)
	err = tx.QueryRowContext(ctx,
		`SELECT fingerprint, done, until, result FROM idempotency_keys WHERE key = ? AND forget_at > ?`,
		key, now.UnixMicro()).Scan(&stored, &done, &until, &result)
	takenOver := err == nil
	switch {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return rec, err
	case done:
		return idempotency.Record{State: idempotency.Done, Fingerprint: stored, Result: result}, nil
	case now.UnixMicro() < until || stored != fingerprint:
		// Live, or lapsed but for another call: only a retry of the same
		// call may take a lapsed key over.
		return idempotency.Record{State: idempotency.InFlight, Fingerprint: stored}, nil
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM idempotency_keys WHERE key = ?`, key); err != nil {
		return rec, err
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM idempotency_keys WHERE fence IN (SELECT fence FROM idempotency_keys WHERE forget_at <= ? LIMIT ?)`,
		now.UnixMicro(), sweepLimit); err != nil {
		return rec, err
	}
	token := rand.Text()
	end := now.Add(lease)
	res, err := tx.ExecContext(ctx,
		`INSERT INTO idempotency_keys (key, fingerprint, token, until, forget_at) VALUES (?, ?, ?, ?, ?)`,
		key, fingerprint, token, end.UnixMicro(), s.forgetAt(end))
	if err != nil {
		return rec, err
	}
	fence, err := res.LastInsertId()
	if err != nil {
		return rec, err
	}
	if err := tx.Commit(); err != nil {
		return rec, err
	}
	return idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint,
		Token: token, Fence: uint64(fence), TakenOver: takenOver}, nil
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
	end := time.Now().Add(lease)
	return s.asHolder(ctx, "extend",
		`UPDATE idempotency_keys SET until = ?, forget_at = ? WHERE key = ? AND token = ? AND done = 0`,
		end.UnixMicro(), s.forgetAt(end), []byte(key), token)
}

// Complete implements [idempotency.Store].
func (s *Store) Complete(ctx context.Context, key, token string, result []byte, ttl time.Duration) error {
	end := time.Now().Add(ttl).UnixMicro()
	return s.asHolder(ctx, "complete",
		`UPDATE idempotency_keys SET done = 1, result = ?, until = ?, forget_at = ? WHERE key = ? AND token = ? AND done = 0`,
		result, end, end, []byte(key), token)
}

// Release implements [idempotency.Store].
func (s *Store) Release(ctx context.Context, key, token string) error {
	return s.asHolder(ctx, "release",
		`DELETE FROM idempotency_keys WHERE key = ? AND token = ? AND done = 0`, []byte(key), token)
}

// asHolder runs a statement that matches a row only while the token holds
// the key. ctx bounds the wait for a turn, not the write: a write cut off
// while it commits could report an error and still be on disk, and the
// caller's next try would then find the key no longer held.
func (s *Store) asHolder(ctx context.Context, op, query string, args ...any) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("sqlitestore: %s: %w", op, err)
	}
	defer conn.Close()
	res, err := conn.ExecContext(context.WithoutCancel(ctx), query, args...)
	if err != nil {
		return fmt.Errorf("sqlitestore: %s: %w", op, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("sqlitestore: %s: %w", op, err)
	}
	if n == 0 {
		return idempotency.ErrNotHolder
	}
	return nil
}
