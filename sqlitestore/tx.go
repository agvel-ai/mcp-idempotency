package sqlitestore

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/internal/sqltx"
	"modernc.org/sqlite"
)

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
