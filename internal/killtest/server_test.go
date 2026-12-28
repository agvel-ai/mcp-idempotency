// Package killtest kills real MCP servers in the middle of tool calls and
// counts what their tools did. It has only tests.
//
// The client is a real one too, on HTTP, behind a load balancer that sends it to
// a second server on the same store once the first is gone. A filestore has one
// process at a time, so there the second server starts when the first is gone.
package killtest

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/filestore"
	"github.com/ashwingopalsamy/mcp-idempotency/postgresstore"
	"github.com/ashwingopalsamy/mcp-idempotency/sqlitestore"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// serverConfig is what the parent tells a server process, as JSON in the
// environment.
type serverConfig struct {
	Store     string // "file", "sqlite" or "postgres"
	DSN       string // directory, file, or URL
	Table     string // of the store, for postgres
	Provider  string // base URL of the outside world
	KillAt    string // the point at which the process kills itself
	Unguarded bool   // leave Dedupe out
}

const (
	serverEnv = "KILLTEST_SERVER"
	lease     = 600 * time.Millisecond
)

// Points at which a server can be killed.
var points = []string{"before-claim", "before-effect", "after-effect", "before-response"}

func TestMain(m *testing.M) {
	if raw := os.Getenv(serverEnv); raw != "" {
		var cfg serverConfig
		if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
			panic(err)
		}
		if err := serve(cfg); err != nil {
			fmt.Fprintln(os.Stderr, "server:", err)
			os.Exit(1)
		}
		return
	}
	os.Exit(m.Run())
}

func (c serverConfig) open() (idempotency.Store, *sql.DB, error) {
	switch c.Store {
	case "file":
		s, err := filestore.Open(c.DSN)
		return s, nil, err
	case "sqlite":
		s, err := sqlitestore.Open(c.DSN)
		if err != nil {
			return nil, nil, err
		}
		return s, s.DB(), nil
	}
	db, err := sql.Open("pgx", c.DSN)
	if err != nil {
		return nil, nil, err
	}
	s, err := postgresstore.New(db, postgresstore.Options{Table: c.Table})
	return s, db, err
}

// insertTransfer writes one effect in the store's database.
func (c serverConfig) insertTransfer() string {
	if c.Store == "sqlite" {
		return `INSERT INTO transfers (order_id) VALUES (?)`
	}
	return `INSERT INTO ` + c.Table + `_transfers (order_id) VALUES ($1)`
}

// scope trusts a header, as a server behind an authenticating proxy would.
func scope(_ context.Context, req *mcp.CallToolRequest) string {
	if req.Extra == nil {
		return ""
	}
	return req.Extra.Header.Get("X-Caller")
}

type order struct {
	ID string `json:"id"`
}

type receipt struct {
	Order string `json:"order"`
	// Run differs between two runs of the tool, so a replay shows.
	Run string `json:"run"`
}

func serve(cfg serverConfig) error {
	store, db, err := cfg.open()
	if err != nil {
		return err
	}
	die := func(point string) {
		if cfg.KillAt == point {
			syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		}
	}
	provider := func(ctx context.Context, path, key, id string) (string, error) {
		q := url.Values{"key": {key}, "order": {id}}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, cfg.Provider+path+"?"+q.Encode(), nil)
		if err != nil {
			return "", err
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			return "", err
		}
		defer res.Body.Close()
		b, err := io.ReadAll(res.Body)
		if err == nil && res.StatusCode != http.StatusOK {
			err = errors.New(res.Status)
		}
		return string(b), err
	}

	srv := mcp.NewServer(&mcp.Implementation{Name: "killtest", Version: "1"}, nil)
	add := func(name string, act func(ctx context.Context, id string) error) {
		mcp.AddTool(srv, &mcp.Tool{Name: name}, func(ctx context.Context, _ *mcp.CallToolRequest, in order) (*mcp.CallToolResult, receipt, error) {
			die("before-effect")
			if err := act(ctx, in.ID); err != nil {
				return nil, receipt{}, err
			}
			die("after-effect")
			return nil, receipt{Order: in.ID, Run: fmt.Sprint(os.Getpid(), "-", time.Now().UnixNano())}, nil
		})
	}
	// transfer writes to the store's own database, if there is one.
	effects := map[string]idempotency.Effect{"charge": idempotency.Repeatable}
	if db != nil {
		effects["transfer"] = idempotency.Transactional
	}
	add("transfer", func(ctx context.Context, id string) error {
		var err error
		if tx := idempotency.TxFromContext(ctx); tx != nil {
			_, err = tx.ExecContext(ctx, cfg.insertTransfer(), id)
		} else {
			_, err = db.ExecContext(ctx, cfg.insertTransfer(), id)
		}
		return err
	})
	// charge goes to a provider that acts once per key.
	add("charge", func(ctx context.Context, id string) error {
		_, err := provider(ctx, "/charge", idempotency.KeyFromContext(ctx), id)
		return err
	})
	// mail goes to a provider that acts on every request.
	add("mail", func(ctx context.Context, id string) error {
		_, err := provider(ctx, "/mail", idempotency.KeyFromContext(ctx), id)
		return err
	})
	// letter does too, but the provider can be asked about it.
	add("letter", func(ctx context.Context, id string) error {
		_, err := provider(ctx, "/mail", idempotency.KeyFromContext(ctx), id)
		return err
	})
	srv.AddTool(idempotency.StatusTool(store, scope))

	if !cfg.Unguarded {
		srv.AddReceivingMiddleware(idempotency.Dedupe(store, idempotency.DedupeOptions{
			Scope:        scope,
			Covers:       func(tool string) bool { return tool != idempotency.StatusToolName },
			Effects:      effects,
			Lease:        lease,
			InFlightWait: 200 * time.Millisecond,
			Check:        checkLetter(provider),
		}))
	}
	srv.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != "tools/call" {
				return next(ctx, method, req)
			}
			die("before-claim")
			res, err := next(ctx, method, req)
			die("before-response")
			return res, err
		}
	})

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	fmt.Println(l.Addr())
	go func() { // die with the parent
		io.Copy(io.Discard, os.Stdin)
		os.Exit(0)
	}()
	return http.Serve(l, mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv },
		&mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true}))
}

// checkLetter asks the provider whether a letter went out. Mail has no such
// question, so nothing is known about it.
func checkLetter(provider func(ctx context.Context, path, key, id string) (string, error)) func(context.Context, *mcp.CallToolRequest, idempotency.CallInfo) (idempotency.Verdict, error) {
	return func(ctx context.Context, req *mcp.CallToolRequest, info idempotency.CallInfo) (idempotency.Verdict, error) {
		if req.Params.Name != "letter" {
			return idempotency.Verdict{}, nil
		}
		sent, err := provider(ctx, "/sent", info.Key, "")
		switch {
		case err != nil:
			return idempotency.Verdict{}, err
		case strings.TrimSpace(sent) == "0":
			return idempotency.Verdict{Finding: idempotency.DidNotHappen}, nil
		}
		return idempotency.Verdict{Finding: idempotency.Happened, Result: &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: "sent before"}}}}, nil
	}
}
