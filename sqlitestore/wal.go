package sqlitestore

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/internal/onesync"
)

// wal makes commits last.
//
// SQLite would sync its write-ahead log on every commit, while no one else can
// write, so callers would wait for the disk one after another. Here a commit only
// goes to the log, and the file is free again at once. Then its caller waits for a
// sync that began after the commit, and all who wait share one.
//
// SQLite syncs the log itself before it copies commits from it to the database,
// which synchronous(NORMAL) guarantees, so a power cut never leaves more than some
// of the last commits missing: ones nobody was told of.
type wal struct {
	onesync.Group
	path     string
	file     logFile
	syncFile func(path string) error
}

func newWAL(path string) *wal {
	l := &wal{path: path}
	l.syncFile = l.file.sync
	l.Sync = func() error { return l.syncFile(l.path) }
	return l
}

// logFile is the log as an open file. Syncing and closing it does not touch
// SQLite's locks, which are on other files.
type logFile struct {
	f    *os.File
	info fs.FileInfo
}

// sync syncs the log at path.
func (l *logFile) sync(path string) error {
	// SQLite deletes the log when the last connection closes, and may start
	// another one.
	info, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil // all of it is in the database, and synced
	}
	if err != nil {
		return err
	}
	if l.f == nil || !os.SameFile(info, l.info) {
		l.close()
		if l.f, err = os.OpenFile(path, os.O_RDWR, 0); err != nil {
			l.f = nil
			return err
		}
		if l.info, err = l.f.Stat(); err != nil {
			return err
		}
	}
	return l.f.Sync()
}

func (l *logFile) close() {
	if l.f != nil {
		l.f.Close()
		l.f = nil
	}
}

// maxReaders is how many callers can look at once.
const maxReaders = 4

// readers look at keys without waiting for whoever writes.
type readers struct {
	db   *sql.DB
	log  *wal
	idle chan *reader // all but those in use
}

type reader struct {
	conn          *sql.Conn // nil until needed, and after an error
	peek, version *sql.Stmt
	// synced is the version of the database that is known to be on disk, or -1.
	synced int64
}

func newReaders(db *sql.DB, log *wal) *readers {
	rs := &readers{db: db, log: log, idle: make(chan *reader, maxReaders)}
	db.SetMaxIdleConns(maxReaders)
	for range maxReaders {
		rs.idle <- new(reader)
	}
	return rs
}

// peek reports the stored state of a key. If that is Done, it is sure to last.
func (rs *readers) peek(ctx context.Context, key []byte) (rec idempotency.Record, err error) {
	var r *reader
	select {
	case r = <-rs.idle:
	case <-ctx.Done():
		return rec, ctx.Err()
	}
	defer func() {
		if err != nil {
			r.close() // whatever is wrong with it, the next one gets another
		}
		rs.idle <- r
	}()
	if r.conn == nil {
		if err := r.open(ctx, rs.db); err != nil {
			return rec, err
		}
	}
	now := time.Now()
	rec, err = scan(r.peek.QueryRowContext(ctx, key, now.UnixMicro()), now)
	if err != nil || rec.State != idempotency.Done {
		return rec, err
	}
	// The call that is done may still be waiting for the disk, in this process
	// or another. The version changes with every commit by others, and this
	// connection makes none.
	var version int64
	if err := r.version.QueryRowContext(ctx).Scan(&version); err != nil {
		return idempotency.Record{}, err
	}
	if version != r.synced {
		if err := rs.log.Wait(); err != nil {
			return idempotency.Record{}, err
		}
		r.synced = version
	}
	return rec, nil
}

func (r *reader) open(ctx context.Context, db *sql.DB) (err error) {
	if r.conn, err = db.Conn(ctx); err != nil {
		r.conn = nil
		return err
	}
	r.synced = -1
	if r.peek, err = r.conn.PrepareContext(ctx, peekSQL); err != nil {
		return err
	}
	r.version, err = r.conn.PrepareContext(ctx, `PRAGMA data_version`)
	return err
}

func (r *reader) close() {
	if r.conn == nil {
		return
	}
	if r.peek != nil {
		r.peek.Close()
	}
	if r.version != nil {
		r.version.Close()
	}
	r.conn.Close()
	*r = reader{}
}

func (rs *readers) close() error {
	for range maxReaders {
		r := <-rs.idle
		r.close()
		defer func() { rs.idle <- r }() // for calls that come too late, which fail
	}
	return rs.db.Close()
}
