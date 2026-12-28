# Reference

How to install it is in the [README](../README.md), what was measured in [EVALUATION.md](EVALUATION.md).

## Writing a handler

```go
func transfer(ctx context.Context, req *mcp.CallToolRequest, in TransferIn) (*mcp.CallToolResult, TransferOut, error) {
	tx := idempotency.TxFromContext(ctx) // commits with the key; do not end it yourself
	_, err := tx.ExecContext(ctx, `INSERT INTO transfers ...`)
	...
}

func charge(ctx context.Context, req *mcp.CallToolRequest, in ChargeIn) (*mcp.CallToolResult, ChargeOut, error) {
	info, ok := idempotency.InfoFromContext(ctx)
	if !ok {
		return nil, ChargeOut{}, errors.New("send an idempotency key with this call")
	}
	// info.Key: the key as the client sent it. Two tenants may use the same one,
	//   so send the provider idempotency.StepKey(tenant, info.Key).
	// info.TakenOver: an earlier attempt with this key vanished mid-call.
	// info.Fence: grows with every holder of the key; a backend that refuses
	//   lower fences stops a stalled holder from writing late.
	...
}
```

A `Transactional` tool has half of `Lease` to finish (15 seconds by default),
because its transaction is open for that long. If it returns an error result, its
writes are rolled back and the result is kept.

If another call takes the key over, or may have because the store is out of reach,
a handler that will be run again is cancelled with `ErrLeaseLost` as the context's
cause.

`Dedupe` advertises itself: it adds `experimental.idempotency` to the server's
capabilities and marks each covered tool in `tools/list`.

An error result is kept and replayed like any other. The SDK also turns an error
from a handler added with `mcp.AddTool` into an error result, unless it is a bare
`*jsonrpc.Error`. So a handler that cannot tell whether it acted should say so in
its result, or return a bare `*jsonrpc.Error`, which `Dedupe` answers as the
[table below](#what-the-server-does-with-a-key) says. The exceptions are the codes for invalid params and method not
found: they mean the call was refused and release the key, so never return one
after acting.

## Using the client

```go
client := mcp.NewClient(impl, nil)
client.AddSendingMiddleware(idempotency.Retry(idempotency.RetryOptions{
	MaxAttempts: 5,
	MaxElapsed:  30 * time.Second,
}))
cs, _ := client.Connect(ctx, transport, nil)
cs.ListTools(ctx, nil) // Retry learns annotations and dedupe marks here

// Optional: a key that survives a restart of the agent run. Make runID once
// with idempotency.NewKey and save it with the run.
ctx = idempotency.WithKey(ctx, idempotency.StepKey(runID, "refund-1"))
res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "refund", Arguments: args})

if unknown, ok := errors.AsType[*idempotency.OutcomeUnknownError](err); ok {
	// The refund may or may not have happened. Look it up, or call again
	// with WithKey(ctx, unknown.Key). Never call again with a new key.
}
```

## When an outcome is unknown

- **Let the server find out.** `DedupeOptions.Check` runs when a retry arrives. It
  asks the provider and answers `Happened`, `DidNotHappen` or `Unsure`. Until it is
  sure, the client is told to ask again. Setting it changes every `OneShot` tool:
  answer `Unsure` for those you cannot ask about. Say `DidNotHappen` only once the
  first request can no longer arrive, or the tool may act twice.
- **Let the caller look.** `StatusTool` adds a read-only tool, `idempotency_status`,
  that returns what became of a call from its key alone, with the SHA-256 digest of
  the result.
- **Settle it by hand.** `ResolveOutcome` records what an operator found out.

## When the client retries

Per tool, from its MCP annotations, overridden by `RetryOptions.Tools`. A tool
the client has not seen in `tools/list` is treated as a non-idempotent write.

| what happened | read-only | idempotent | other write, server dedupes it | other write, server does not |
|---|---|---|---|---|
| no response (dropped, lost, timed out, HTTP 5xx, reset) | retry | retry, same key | retry, same key | stop: outcome unknown |
| server could not start the call (`-32060`) | retry | retry | retry | retry |
| not settled yet (`-32061`) | n/a | wait, retry | wait, retry | wait, retry |
| error result with `_meta.retryable: true` | retry | retry | retry | retry |
| server says the call was interrupted (`-32063`) or the key is too old (`-32064`) | n/a | stop: outcome unknown | stop: outcome unknown | stop: outcome unknown |
| connection closed | return it | stop: outcome unknown | stop: outcome unknown | stop: outcome unknown |
| other JSON-RPC error | return it | return it | return it | return it |

An error on a retry speaks for that attempt only. If an earlier attempt got no
answer, found the key in progress, or got one of `RetryableCodes`, the caller
gets outcome unknown instead of the error.

"Server dedupes it" means the tool carries `Dedupe`'s mark in `tools/list`, or
the client set `Dedupe: idempotency.DedupeAssumed`. Nothing a tool returns can
grant that trust. Waits use capped exponential backoff with full jitter and
honour the server's `retryAfterMs` hint.

Keys are made with `NewKey` for each call unless the caller sets one.
`StepKey(run, step)` gives a stable key for one step of a run made with `NewKey`, so a restarted
agent sends the same key for the same step, and two intended identical calls in
different steps stay two calls. A step's key is as old as its run, so set `TTL` above
your longest run. Keys are not derived from arguments, which would
merge such calls.

## What the server does with a key

A result marked `executed` or `replayed` is the answer of a run that took place, or what
a `Check` or an operator found out. It can be an error the tool returned.

| case | answer |
|---|---|
| first call | runs it, renewing the lease while it runs, and keeps the result for `TTL` |
| duplicate while the first runs | waits up to `InFlightWait` for its result, then `-32061` |
| duplicate after it finished | the stored result, with `_meta.idempotency-status: replayed` |
| same key, other tool or arguments | `-32062` conflict |
| holder's lease lapsed (process died) | `OneShot`: `-32063` outcome unknown, or what `Check` finds; `Repeatable`: runs it again |
| handler returned a JSON-RPC error, was cancelled or panicked after it may have acted | `OneShot`: `-32063` outcome unknown, kept for replay; with a `Check`, or `Repeatable`: `-32061`, and the next retry checks or runs it again |
| the same in a `Transactional` tool | rolled back; `-32060`, safe to retry with the same key |
| the database did not confirm a commit | `-32061`; the retry finds out |
| no record, and the key is older than `MaxKeyAge` (`TTL` by default) | `-32064`, not run |
| handler returned an error with `_meta.retryable: true` | the result, with status `released`; a retry runs again (see below) |
| call refused before it ran (unknown tool) | the error; the key is released (see below) |
| store failed before running | `-32060` not started, safe to retry with the same key |
| store failed after running | the result, with status `unrecorded` |
| result too large, or not a tool result (a task handle) | returned once; a retry gets `-32065` |

If a `Repeatable` tool is run again after an interrupted call and then says that it did
nothing, or refuses, the first run may still have acted. The key stays taken and the
answer is `-32061`. If the tool never says anything else, only `ResolveOutcome` or
`TTL` ends that.

Every store forgets a key `TTL` after its call ended, or after its holder
vanished. `MemoryStore` also bounds itself with `MaxEntries`: past it, new keys get
`ErrStoreFull`.

Calls in one process share their writes to a `sqlitestore` file and their syncs to disk.
A `Transactional` tool has the file to itself while it runs, and processes that share a
file take turns, each waiting up to 5 seconds for the other. A call waits for its turn
until its context ends, and is then answered as not started. A `Transactional` call waits
no longer than `InFlightWait`, and then gets `-32061`.

`filestore` keeps an append-only log in a directory. Calls that wait for the disk
at the same moment share one write and one sync. The oldest file of the log is deleted
once every key in it has expired, so one key that is kept for long keeps all later files.
Keys stay in memory, results on disk. The process has the
directory to itself, so a new version of a server cannot start until the old one has
stopped. If the disk fails, or the log is damaged before its last write, the store
refuses to work instead of forgetting keys. Damage to the last write looks like
one that a crash cut short, so it is dropped, with the changes of every call that shared it.

## Stores

| store | for | `Transactional` |
|---|---|---|
| `postgresstore` | servers on several machines | yes |
| `sqlitestore` | servers on one machine, no cgo | yes |
| `filestore` | one process, no database, not on Windows | no |
| `NewMemoryStore` | tests: a restart forgets every key | no |

Your own store works too, if it passes [`storetest`](#writing-a-store).

## Wire contract

| name | value |
|---|---|
| request key | `params._meta["idempotency-key"]`, a string of 1 to 255 bytes |
| result status | `_meta["idempotency-status"]`: `executed`, `replayed`, `released` or `unrecorded` |
| server capability | `capabilities.experimental.idempotency`: `{metaKey, ttlSeconds}` |
| tool mark | `tools/list` tool `_meta.idempotency.dedupe: true` |
| `-32060` | this call did nothing, but an earlier one with the key may have; `data.retryAfterMs` |
| `-32061` | not settled yet; ask again with the same key; `data.retryAfterMs` |
| `-32062` | key conflict |
| `-32063` | outcome unknown |
| `-32064` | the key is older than the server remembers; not run |
| `-32065` | ran, result not kept |

Any client or server in another language can follow this contract.

## Writing a store

Implement `Store` on your database and run the conformance suite:

```go
func TestMyStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) idempotency.Store { return newMyStore(t) })
}
```

`storetest.RunTx` checks a `TxStore`, which is what `Transactional` tools need.

Each key's operations must be linearizable, and a holder keeps its key past
its lease until another call takes it over. Keys hold bytes a client chose, a
zero byte included. If the answer to a write is lost, the store should find out
what became of it.
