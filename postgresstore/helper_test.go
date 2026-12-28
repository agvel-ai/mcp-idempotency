package postgresstore_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/agvel-ai/mcp-idempotency/postgresstore"
	"github.com/agvel-ai/mcp-idempotency/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

// openDB opens the database the tests may write to. Every test makes tables of
// its own.
func openDB(t testing.TB) *sql.DB {
	t.Helper()
	url := os.Getenv("IDEMPOTENCY_TEST_POSTGRES")
	if url == "" {
		t.Skip("IDEMPOTENCY_TEST_POSTGRES is not set")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

var tables atomic.Int64

func newStore(t testing.TB, db *sql.DB) (*postgresstore.Store, string) {
	t.Helper()
	opts := postgresstore.Options{Table: fmt.Sprintf("keys_%d_%d", os.Getpid(), tables.Add(1))}
	schema, err := postgresstore.Schema(opts)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // running it again changes nothing
		if _, err := db.Exec(schema); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { db.Exec(`DROP TABLE ` + opts.Table) })
	s, err := postgresstore.New(db, opts)
	if err != nil {
		t.Fatal(err)
	}
	return s, opts.Table
}

func newTx(t *testing.T, db *sql.DB) (*postgresstore.Store, storetest.Effects) {
	s, table := newStore(t, db)
	effects := "effects_" + table
	if _, err := db.Exec(`CREATE TABLE ` + effects + ` (id bigint GENERATED ALWAYS AS IDENTITY, n int)`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Exec(`DROP TABLE ` + effects) })
	return s, storetest.Effects{
		Insert: `INSERT INTO ` + effects + ` (n) VALUES (1)`,
		Broken: `INSERT INTO nowhere VALUES (1)`,
		Count: func(t *testing.T) (n int) {
			if err := db.QueryRow(`SELECT count(*) FROM ` + effects).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n
		},
	}
}

// lossyConnector makes connections that count their round trips and fail on
// request.
type lossyConnector struct {
	driver.Connector
	trips     atomic.Int64
	loseClaim atomic.Bool  // lose the answer to the next claim in one statement
	badSent   atomic.Bool  // the same, but report driver.ErrBadConn, as lib/pq does
	badUnsent atomic.Bool  // report driver.ErrBadConn without running the next such claim
	lose      atomic.Bool  // lose the answer to the next commit
	outage    atomic.Int64 // then fail to begin this many transactions
	delay     atomic.Bool  // hold back the next claim until arrive
	late      func(context.Context) error

	badTakeover atomic.Bool // report driver.ErrBadConn for the next claim that takes more
	between     func()      // called once that one's transaction is over
}

func openLossy(t *testing.T) (*sql.DB, *lossyConnector) {
	t.Helper()
	url := os.Getenv("IDEMPOTENCY_TEST_POSTGRES")
	cfg, err := pgx.ParseConfig(url)
	if url == "" || err != nil {
		t.Skip("IDEMPOTENCY_TEST_POSTGRES is not set: ", err)
	}
	c := &lossyConnector{Connector: stdlib.GetConnector(*cfg)}
	db := sql.OpenDB(c)
	t.Cleanup(func() { db.Close() })
	return db, c
}

func (c *lossyConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return lossyConn{conn.(*stdlib.Conn), c}, nil
}

// arrive lets the claim that was held back reach the database.
func (c *lossyConnector) arrive(t *testing.T) {
	t.Helper()
	if c.late == nil {
		t.Fatal("no claim was held back")
	}
	if err := c.late(t.Context()); err != nil {
		t.Fatal(err)
	}
	c.late = nil
}

type lossyConn struct {
	*stdlib.Conn
	c *lossyConnector
}

func (c lossyConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.c.trips.Add(1)
	return c.Conn.ExecContext(ctx, query, args)
}

func (c lossyConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.c.trips.Add(1)
	if strings.HasPrefix(query, "INSERT INTO") && c.c.badTakeover.CompareAndSwap(true, false) {
		return nil, driver.ErrBadConn
	}
	if !strings.HasPrefix(query, "WITH took") {
		return c.Conn.QueryContext(ctx, query, args)
	}
	run := func(ctx context.Context, conn driver.QueryerContext) error {
		rows, err := conn.QueryContext(ctx, query, args)
		if err != nil {
			return err
		}
		if err := rows.Next(make([]driver.Value, len(rows.Columns()))); err != nil && err != io.EOF {
			return err
		}
		return rows.Close()
	}
	switch {
	case c.c.delay.CompareAndSwap(true, false):
		c.c.late = func(ctx context.Context) error {
			conn, err := c.c.Connector.Connect(ctx)
			if err != nil {
				return err
			}
			defer conn.Close()
			return run(ctx, conn.(*stdlib.Conn))
		}
		return nil, errors.New("connection lost")
	case c.c.loseClaim.CompareAndSwap(true, false):
		if err := run(ctx, c.Conn); err != nil {
			return nil, err
		}
		return nil, errors.New("connection lost")
	case c.c.badSent.CompareAndSwap(true, false):
		if err := run(ctx, c.Conn); err != nil {
			return nil, err
		}
		return nil, driver.ErrBadConn
	case c.c.badUnsent.CompareAndSwap(true, false):
		return nil, driver.ErrBadConn
	}
	return c.Conn.QueryContext(ctx, query, args)
}

func (c lossyConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	c.c.trips.Add(1)
	if !c.c.lose.Load() && !c.c.loseClaim.Load() && c.c.outage.Add(-1) >= 0 {
		return nil, errors.New("the database is starting up")
	}
	tx, err := c.Conn.BeginTx(ctx, opts)
	return lossyTx{tx, c.c}, err
}

type lossyTx struct {
	driver.Tx
	c *lossyConnector
}

func (tx lossyTx) Rollback() error {
	err := tx.Tx.Rollback()
	if f := tx.c.between; f != nil && !tx.c.badTakeover.Load() {
		tx.c.between = nil
		f()
	}
	return err
}

func (tx lossyTx) Commit() error {
	err := tx.Tx.Commit()
	if err == nil && tx.c.lose.CompareAndSwap(true, false) {
		return errors.New("connection lost")
	}
	return err
}
