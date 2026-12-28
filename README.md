<p align="center">
  <img src="docs/assets/logo.svg" width="112" alt="mcp-idempotency logo">
</p>

<h1 align="center">mcp-idempotency</h1>

<p align="center">
  <b>Retry MCP tool calls without doing the work twice.</b><br>
  Client retry and server deduplication, as middleware for the official Go SDK.
</p>

<p align="center">
  <img alt="Go 1.26" src="https://img.shields.io/badge/go-1.26-00ADD8">
  <img alt="go-sdk v1.9.1" src="https://img.shields.io/badge/modelcontextprotocol%2Fgo--sdk-v1.9.1-0f172a">
  <img alt="status: experimental" src="https://img.shields.io/badge/status-experimental-f59e0b">
</p>

An agent that calls `refund` and loses the response has two bad options: retry
and maybe refund twice, or give up and report a failure for a refund that
happened. mcp-idempotency removes the dilemma. Every write carries a key, the
server runs each key at most once, and when nobody can know whether a call
acted, the caller is told exactly that, with the key to reconcile.

**1,000 orders × 5 seeds, with dropped requests and lost responses:** blind
retry charged 1,230 duplicates; mcp-idempotency charged none, and every order
succeeded.

```go
srv.AddReceivingMiddleware(idempotency.Dedupe(store, idempotency.DedupeOptions{Scope: idempotency.SingleTenant}))
client.AddSendingMiddleware(idempotency.Retry(idempotency.RetryOptions{}))
```

```
go get github.com/ashwingopalsamy/mcp-idempotency
```

## What it guarantees, and what it does not

- **At most one run per key**, per scope, while the key's record lives (`TTL`,
  24 hours by default), provided every server replica shares one store that is
  linearizable per key. A retry after the TTL runs again.
- **No false answers.** A caller is told "executed" or "replayed" only when the
  call ran to the end. When a call may have acted and its result is lost (a
  crash, a lapsed lease, a cancelled handler, a failed store write), the
  caller gets outcome unknown, with the key to reconcile with.
- **Not exactly-once effects.** The handler's effect and the store's record are
  two writes. The effect happens exactly once only when the handler commits
  both together, or passes the key (`KeyFromContext`) or fence
  (`CallInfo.Fence`) to a backend that deduplicates.
- **The store decides what survives a restart.** `MemoryStore` forgets every key.
  `sqlitestore` keeps them in a SQLite file, for servers on one machine.
  Replicas on several machines need a `Store` on a shared database;
  `storetest` checks one.

## Measured

Full method, rival comparison and caveats: [docs/EVALUATION.md](docs/EVALUATION.md).

1,000 orders × 5 seeds over the SDK's in-memory transport, 10% of requests
dropped, 20% of responses lost after the server ran the call:

| strategy | succeeded | outcome unknown | other errors | duplicate charges |
|---|---:|---:|---:|---:|
| no retry | 72.1% | 0.0% | 27.9% | 0 |
| blind retry | 100.0% | 0.0% | 0.0% | 1230 |
| keys, server without Dedupe | 72.1% | 27.9% | 0.0% | 0 |
| keys + Dedupe | 100.0% | 0.0% | 0.0% | 0 |
| blind retry, tool deduplicates by order id | 100.0% | 0.0% | 0.0% | 0 |

The last row is the honest baseline: a tool whose backend already deduplicates
by a natural key gets the same result from blind retries. This package is for
tools without one, or whose key the agent cannot know in advance.

With attempts that time out while the handler is still writing, blind retry
charged 4,200 duplicates in 1,800 orders and no retry reported 600 completed
charges as failed; keys with `Dedupe` charged no duplicates and reported those
calls as outcome unknown.

In 1,000 calls with a simulated crash after the effect in one attempt in ten,
retries repeated 120 effects with `MemoryStore`. With `sqlitestore` they
repeated none, and 102 calls were reported as outcome unknown. A test also kills
a real server process mid-call and checks the same on the file it leaves.

The comparison with six other MCP retry and dedupe tools runs **models** of
them: small Go versions of each policy, written from its source. Their own code
was not run. Against those models, mcp-idempotency with `sqlitestore` is clean
or honest in every scenario. One rival
([tripl3tr3s/mcp-tool-idempotency](https://github.com/tripl3tr3s/mcp-tool-idempotency))
comes close with four non-default settings and a durable store.

Overhead of retry and dedupe on a write over the in-memory transport: about
13 µs and 107 allocations per call with `MemoryStore`. `sqlitestore` adds about
8 ms, two synced writes, on an Apple M4 Pro.

## Usage

Server:

```go
store, err := sqlitestore.Open("keys.db") // or idempotency.NewMemoryStore()

srv := mcp.NewServer(impl, nil)
mcp.AddTool(srv, &mcp.Tool{Name: "refund"}, refund)

srv.AddReceivingMiddleware(idempotency.Dedupe(store, idempotency.DedupeOptions{
	// Required: the namespace of a key, so tenants cannot collide or read
	// each other's results. idempotency.SingleTenant shares one on purpose.
	Scope: func(ctx context.Context, req *mcp.CallToolRequest) string {
		return tenantOf(req)
	},
}))
```

`Dedupe` advertises itself: it adds `experimental.idempotency` to the server's
capabilities and marks each covered tool in `tools/list`. Inside a handler:

```go
func refund(ctx context.Context, req *mcp.CallToolRequest, in RefundIn) (*mcp.CallToolResult, RefundOut, error) {
	info, _ := idempotency.InfoFromContext(ctx)
	// info.Key: pass to a provider that takes idempotency keys.
	// info.TakenOver: an earlier attempt with this key vanished mid-call
	//   (only with TakeoverRerun); check downstream state before acting.
	// info.Fence: grows with every acquisition; a backend that refuses
	//   lower fences stops a stalled holder from writing late.
	...
}
```

A handler whose key is taken over by another call is cancelled with
`ErrLeaseLost` as the context's cause.

An error result is kept and replayed like any other. The SDK also turns an error
from a handler added with `mcp.AddTool` into an error result, unless it is a bare
`*jsonrpc.Error`. So a handler that cannot tell whether it acted should say so in
its result, or return a bare `*jsonrpc.Error`, which `Dedupe` answers with
outcome unknown. The exceptions are the codes for invalid params and method not
found: they mean the call was refused and release the key, so never return one
after acting.

Client:

```go
client := mcp.NewClient(impl, nil)
client.AddSendingMiddleware(idempotency.Retry(idempotency.RetryOptions{
	MaxAttempts: 5,
	MaxElapsed:  30 * time.Second,
}))
cs, _ := client.Connect(ctx, transport, nil)
cs.ListTools(ctx, nil) // Retry learns annotations and dedupe marks here

// Optional: a key that survives a restart of the agent run.
ctx = idempotency.WithKey(ctx, idempotency.StepKey(runID, "refund-1"))
res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "refund", Arguments: args})

if unknown, ok := errors.AsType[*idempotency.OutcomeUnknownError](err); ok {
	// The refund may or may not have happened. Look it up, or call again
	// with WithKey(ctx, unknown.Key). Never call again with a new key.
}
```

`example_test.go` is a complete program.

## When the client retries

Per tool, from its MCP annotations, overridden by `RetryOptions.Tools`. A tool
the client has not seen in `tools/list` is treated as a non-idempotent write.

| what happened | read-only | idempotent | other write, server dedupes it | other write, server does not |
|---|---|---|---|---|
| no response (dropped, lost, timed out, HTTP 5xx, reset) | retry | retry, same key | retry, same key | stop: outcome unknown |
| server could not start the call (`-32060`) | retry | retry | retry | retry |
| key still in progress (`-32061`) | n/a | wait, retry | wait, retry | wait, retry |
| error result with `_meta.retryable: true` | retry | retry | retry | retry |
| server says the call was interrupted (`-32063`) | n/a | stop: outcome unknown | stop: outcome unknown | stop: outcome unknown |
| connection closed | return it | return it | stop: outcome unknown | stop: outcome unknown |
| other JSON-RPC error | return it | return it | return it | return it |

An error on a retry speaks for that attempt only. If an earlier attempt got no
answer, found the key in progress, or got one of `RetryableCodes`, the caller
gets outcome unknown instead of the error.

"Server dedupes it" means the tool carries `Dedupe`'s mark in `tools/list`, or
the client set `Dedupe: idempotency.DedupeAssumed`. Nothing a tool returns can
grant that trust. Waits use capped exponential backoff with full jitter and
honour the server's `retryAfterMs` hint.

Keys are random per call unless the caller sets one. `StepKey(run, step)` gives
a stable key for one step of a run, so a restarted agent sends the same key for
the same step, and two intended identical calls in different steps stay two
calls. Keys are not derived from arguments, which would merge such calls.

## What the server does with a key

| case | answer |
|---|---|
| first call | runs it, renewing the lease while it runs, and keeps the result for `TTL` |
| duplicate while the first runs | waits up to `InFlightWait` for its result, then `-32061` |
| duplicate after it finished | the stored result, with `_meta.idempotency-status: replayed` |
| same key, other tool or arguments | `-32062` conflict |
| holder's lease lapsed (process died) | `-32063` outcome unknown by default; `TakeoverRerun` runs it again |
| handler returned a JSON-RPC error, was cancelled or panicked after it may have acted | `-32063` outcome unknown, kept for replay |
| handler returned `_meta.retryable: true` | the key is released; a retry runs again |
| call refused before it ran (unknown tool) | the error; the key is released |
| store failed before running | `-32060` not started, safe to retry |
| store failed after running | the result, with status `unrecorded` |
| result too large, or not a tool result (a task handle) | returned once; a retry gets `-32065` |

`MemoryStore` bounds itself with `MaxEntries` (new keys get `ErrStoreFull`
past it) and sweeps lapsed leases after `LapsedRetention`.

Processes that share a `sqlitestore` file take turns to write. With two stores
open on one file and 8 callers writing nonstop, the slowest call took 3 seconds.
Only the call's context bounds the whole wait: callers in one process queue
first, and then each waits up to 5 seconds for the other process. A new call that
gives up is answered as not started.

## Wire contract

| name | value |
|---|---|
| request key | `params._meta["idempotency-key"]`, a string of 1 to 255 bytes |
| result status | `_meta["idempotency-status"]`: `executed`, `replayed` or `unrecorded` |
| server capability | `capabilities.experimental.idempotency`: `{metaKey, ttlSeconds}` |
| tool mark | `tools/list` tool `_meta.idempotency.dedupe: true` |
| `-32060` | not started; `data.retryAfterMs` |
| `-32061` | in progress |
| `-32062` | key conflict |
| `-32063` | outcome unknown |
| `-32065` | ran, result not kept |

Any client or server in another language can follow this contract.

## Writing a store

Implement `Store` on your database and run the conformance suite:

```go
func TestMyStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) idempotency.Store { return newMyStore(t) })
}
```

Each key's operations must be linearizable, and a holder keeps its key past
its lease until another call takes it over. Keys hold bytes a client chose, a
zero byte included. A write that returns an error should not have taken effect:
`Dedupe` tries again, and would be told that another call took the key.

## Related work

Tools read for the comparison, at pinned commits (see docs/EVALUATION.md):
[ogdevhq/mcp-retry-safe](https://github.com/ogdevhq/mcp-retry-safe) (TypeScript client and server, durable stores),
[tripl3tr3s/mcp-tool-idempotency](https://github.com/tripl3tr3s/mcp-tool-idempotency) (TypeScript server store),
[krish-shahh/mcp-idempotent](https://github.com/krish-shahh/mcp-idempotent) (TypeScript proxy, derived keys),
[oscarbol09/mcp-redoubt](https://github.com/oscarbol09/mcp-redoubt) (Go proxy, on-disk store),
[cinar/mcp-resile](https://github.com/cinar/mcp-resile) (Go gateway, retries policy-matched tools on 502, 503 and 504),
[finemcp/finemcp](https://github.com/finemcp/finemcp) (Go caching middleware).
The key header follows the IETF draft
[The Idempotency-Key HTTP Header Field](https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/);
the canonical JSON for fingerprints is [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785).

## Status

Experimental. Tested with `go test -race ./...` on Go 1.26 and 1.27 and go-sdk
v1.9.1. The SQLite driver, `modernc.org/sqlite`, needs no cgo and is compiled in
only if you import `sqlitestore`.
No licence has been chosen yet.
