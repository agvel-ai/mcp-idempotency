---
name: mcp-idempotency
description: Add github.com/agvel-ai/mcp-idempotency to a Go MCP server or client so a retried tool call does not act twice. Use when a server built on github.com/modelcontextprotocol/go-sdk has tools that pay, send or write, when retries after timeouts or lost responses cause duplicates, or when handling idempotency keys or OutcomeUnknownError.
license: Apache-2.0
metadata:
  author: Ashwin Gopalsamy
---

# Add mcp-idempotency

Middleware for the official Go SDK. A call carries a key in
`_meta["idempotency-key"]`; the server runs each key once and replays the stored
result. Needs Go 1.26; built and tested with go-sdk v1.9.1.

```sh
go get github.com/agvel-ai/mcp-idempotency
```

The package is `idempotency`; the durable stores are its subpackages
`postgresstore`, `sqlitestore` and `filestore`. `jsonrpc` below is
`github.com/modelcontextprotocol/go-sdk/jsonrpc`.

**Find out who calls the server first.** A call without a key is not
deduplicated (only `Transactional` tools still get a transaction). A key comes
from `Retry` in a Go client, or from code that sets `_meta`. A model cannot set it
through tool arguments. If the callers send no key, say so to the user: the server
change alone protects nothing.

## 1. Choose an effect for each tool

Take the first row that is true.

| the tool | setting | the handler must |
|---|---|---|
| only reads | none; set `ReadOnlyHint` in its annotations, so that `Retry` retries it without a key | |
| writes only to the database that holds the keys | `Transactional` | write through `TxFromContext` |
| calls a provider that acts once per idempotency key | `Repeatable` | pass the key to the provider |
| calls something that can be asked whether it happened | `OneShot` with `Check` | send something it can be asked about |
| anything else, or unsure | `OneShot` (the default, not listed) | |

A tool wrongly marked `Repeatable` or `Transactional` acts twice. If unsure, leave
it `OneShot`.

## 2. Choose a store

All replicas of a server must share one.

| runs as | store | `Transactional` |
|---|---|---|
| several machines | `postgresstore` | yes |
| one machine | `sqlitestore.Open("keys.db")` | yes |
| one process, no database, not Windows | `filestore.Open("keys")` | no |
| tests only: forgets every key on restart | `idempotency.NewMemoryStore()` | no |

PostgreSQL takes any `database/sql` driver, such as
`github.com/jackc/pgx/v5/stdlib`. `postgresstore.New(db, postgresstore.Options{})`
returns the store and an error. `postgresstore.Schema(postgresstore.Options{})`
returns the `CREATE TABLE` statement and an error: put the statement in a
migration. Stores delete expired keys themselves. With `sqlitestore`, create the
tables of `Transactional` tools through `store.DB()`: they live in the same file.

## 3. Install, with a Scope

`Scope` names whose key it is. It must differ between any two callers who may not
see each other's results, so use the authenticated identity: if user IDs repeat
across tenants, return `idempotency.StepKey(tenant, user)`. Never the session or
request ID, which change on a retry, and never a tool argument. A server with one
user passes `idempotency.SingleTenant`.

```go
func scope(_ context.Context, req *mcp.CallToolRequest) string {
	if req.Extra != nil && req.Extra.TokenInfo != nil {
		return req.Extra.TokenInfo.UserID // set by your auth.TokenVerifier
	}
	return "" // the call is refused
}

func install(srv *mcp.Server, store idempotency.Store) {
	srv.AddReceivingMiddleware(idempotency.Dedupe(store, idempotency.DedupeOptions{
		Scope: scope,
		Effects: map[string]idempotency.Effect{
			"add_note": idempotency.Transactional,
			"charge":   idempotency.Repeatable,
		},
		// Refuse these without a key. Drop it if some callers send none.
		RequireKey: func(tool string) bool { return tool == "charge" || tool == "send_mail" },
		Check:      check, // see below
	}))
	srv.AddTool(idempotency.StatusTool(store, scope)) // idempotency_status
}
```

Middleware that can reject a call (auth, rate limits) must run before `Dedupe`:
list it earlier in the same `AddReceivingMiddleware` call, or add it in a later
one.

## 4. Write the handlers

`Transactional`. Never commit or roll back the transaction. The handler has half of
`Lease` to finish, 15 seconds by default. With `sqlitestore`, do not use
`store.DB()` here: it waits for this transaction.

```go
type noteIn struct {
	Body string `json:"body"`
}

func addNote(ctx context.Context, _ *mcp.CallToolRequest, in noteIn) (*mcp.CallToolResult, any, error) {
	tx := idempotency.TxFromContext(ctx)
	_, err := tx.ExecContext(ctx, `INSERT INTO notes (body) VALUES ($1)`, in.Body)
	if err != nil {
		// Rolled back, and a retry runs again.
		return nil, nil, &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: err.Error()}
	}
	return nil, map[string]any{"saved": true}, nil
}
```

`Repeatable`. The provider sees every tenant's keys as one namespace, so hash the
tenant into the key: `StepKey` does it without collisions and keeps it short.
Every retry of an unsettled call restarts the `TTL` window (24 hours by default),
so a late one can outlast the provider's memory of the key. Refuse that one.
`info.TakenOver` says that an earlier call with the key ended without a result, so
it may have acted.

```go
type chargeIn struct {
	AmountMinor int64 `json:"amount_minor"`
}

// These stand for your provider: how long it remembers a key, its call, and the
// error that call returns for a definite no.
const providerKeeps = 24 * time.Hour

var (
	providerCharge func(ctx context.Context, idempotencyKey string, amountMinor int64) (string, error)
	errDeclined    = errors.New("card declined")
)

func providerKey(ctx context.Context, req *mcp.CallToolRequest, key string) string {
	return idempotency.StepKey(scope(ctx, req), key)
}

// unsure says that the tool cannot tell whether it acted.
func unsure(err error) error {
	return &jsonrpc.Error{Code: jsonrpc.CodeInternalError, Message: err.Error()}
}

func charge(ctx context.Context, req *mcp.CallToolRequest, in chargeIn) (*mcp.CallToolResult, any, error) {
	info, ok := idempotency.InfoFromContext(ctx)
	if !ok {
		return nil, nil, errors.New("send an idempotency key with this call")
	}
	made, timed := idempotency.KeyTime(info.Key) // a key without a time may be any age
	if info.TakenOver && (!timed || time.Since(made) > providerKeeps) {
		return nil, nil, unsure(errors.New("too old to run again safely"))
	}
	id, err := providerCharge(ctx, providerKey(ctx, req, info.Key), in.AmountMinor)
	switch {
	case errors.Is(err, errDeclined):
		return nil, nil, err // final: kept, and every retry gets it
	case err != nil:
		return nil, nil, unsure(err) // a retry runs again with the same key
	}
	return nil, map[string]any{"charge_id": id}, nil
}
```

`Check` runs when a retry finds that a `OneShot` call died, or failed without
saying whether it acted. `DidNotHappen` runs the tool again, so say it only when
the first request can no longer arrive; "not found yet" is `Unsure`.

Setting `Check` changes every `OneShot` tool. Where it answers `Unsure`, as it
must for tools it cannot ask about, retries get "not settled" (`-32061`) instead of
a final "outcome unknown", until the key expires or someone settles it (section 6).

```go
// mailSent stands for asking the mail provider about a key.
var mailSent func(ctx context.Context, idempotencyKey string) (bool, error)

func check(ctx context.Context, req *mcp.CallToolRequest, info idempotency.CallInfo) (idempotency.Verdict, error) {
	if req.Params.Name != "send_mail" {
		return idempotency.Verdict{}, nil // Unsure
	}
	sent, err := mailSent(ctx, providerKey(ctx, req, info.Key))
	if err != nil || !sent {
		return idempotency.Verdict{}, err
	}
	out := `{"sent":true}` // shaped like the tool's own result
	return idempotency.Verdict{Finding: idempotency.Happened, Result: &mcp.CallToolResult{
		Content:           []mcp.Content{&mcp.TextContent{Text: out}},
		StructuredContent: json.RawMessage(out),
	}}, nil
}
```

The handler of such a tool sends
`providerKey(ctx, req, idempotency.KeyFromContext(ctx))` with its request, so that
`Check` can find it. That is why it needs `RequireKey`: without a key there is
nothing to send or to look up.

### What a handler returns decides what a retry does

For tools added with `mcp.AddTool`:

| what happened | return | a retry with the key |
|---|---|---|
| it worked | the result | gets the stored result |
| refused for good (card declined) | an ordinary error | gets the same error |
| did nothing, try later | `&mcp.CallToolResult{IsError: true, Meta: mcp.Meta{"retryable": true}}` | runs it |
| cannot tell whether it acted | a bare `*jsonrpc.Error` with `CodeInternalError` | `OneShot`: outcome unknown, or what `Check` says. `Repeatable`: runs it again. `Transactional`: rolled back, runs it |

Sort provider errors with care. A refusal that no retry can change is final. Only a
request that certainly did nothing (never connected, rate limited) is "try later".
A timeout or a 5xx is "cannot tell".

An ordinary error is stored, even a timeout. Do not wrap the `*jsonrpc.Error`, and
never return `CodeInvalidParams` or `CodeMethodNotFound` after acting: they free
the key. A handler added with `srv.AddTool` is different: any error it returns
means "cannot tell", so it says no with an `IsError` result.

## 5. Send the same key on a retry

Go client: install `Retry`, list the tools once, and give one intended action one
key. By default `Retry` makes 4 attempts, waits while a call is not settled, and
then returns `OutcomeUnknownError`.

```go
func connect(ctx context.Context, t mcp.Transport) (*mcp.ClientSession, error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "agent"}, nil)
	client.AddSendingMiddleware(idempotency.Retry(idempotency.RetryOptions{}))
	cs, err := client.Connect(ctx, t, nil)
	if err != nil {
		return nil, err
	}
	for _, err := range cs.Tools(ctx, nil) { // Retry learns what is safe to retry
		if err != nil {
			return nil, err
		}
	}
	return cs, nil
}

// runID comes from idempotency.NewKey, made once and saved with the agent run.
func chargeOnce(ctx context.Context, cs *mcp.ClientSession, runID string, args chargeIn) (*mcp.CallToolResult, error) {
	ctx = idempotency.WithKey(ctx, idempotency.StepKey(runID, "charge-1"))
	res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge", Arguments: args})
	if unknown, ok := errors.AsType[*idempotency.OutcomeUnknownError](err); ok {
		// It may have happened. Keep unknown.Key. Call again with
		// idempotency.WithKey(ctx, unknown.Key) and the same arguments, or ask
		// idempotency_status. Never call again with a new key.
		log.Printf("outcome unknown, key %s", unknown.Key)
	}
	return res, err // res.IsError is a tool error, not err
}
```

Without `WithKey`, `Retry` makes a key for each `CallTool`, which covers its own
retries only. So delete retry loops around `CallTool`, which would send a new key
on each pass, and set `RetryOptions.AttemptTimeout` for a deadline per attempt.
Never reuse a `WithKey` context for another action.

Other clients send `"_meta": {"idempotency-key": "..."}` in the `tools/call`
params (1 to 255 bytes), the same on every retry. Error codes: `-32060` this
attempt did nothing (an earlier one may have), retry with the same key; `-32061`
ask again with the same key; `-32062` key used for another call; `-32063` outcome
unknown; `-32064` key too old; `-32065` ran, result not kept.

A key made up by hand runs again once `TTL` has passed. A key from `NewKey`, or
from `StepKey` with such a run, is refused then; `RequireTimedKeys` refuses all
others. A `StepKey` is as old as its run: by default, a new step of a run that is
a day old gets `-32064`. Set `DedupeOptions.TTL` above your longest run.

## 6. Settle what stays unknown

An operator who learns what happened records it. A nil result means that it did not
happen, and the next call runs.

```go
func settleAsNotDone(ctx context.Context, store idempotency.Store, tenant, key string) error {
	return idempotency.ResolveOutcome(ctx, store, tenant, key, nil)
}
```

## Check the work

Call a write tool twice with one key: the second result has
`_meta["idempotency-status"]` set to `replayed`, and the effect happened once. The
in-memory transport carries no token, so a `Scope` that needs one refuses the call
there: test over HTTP, or pass `SingleTenant` in the test.
