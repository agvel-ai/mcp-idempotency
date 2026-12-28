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
happened. mcp-idempotency removes the dilemma. Every write carries a key, a
call whose result is stored is not run again, and when nobody can know whether a
call acted, the caller is told exactly that, with the key to reconcile.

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

## What it guarantees, by what your tool does

A server can die after a tool acts and before anyone hears about it. What can be
promised then depends on the tool, so you say what each tool is:

| your tool | `Effect` | if the server dies mid-call |
|---|---|---|
| writes to the same database as the keys | `Transactional` | the write happens exactly once: it commits together with the key |
| passes the key to a provider that acts once per key | `Repeatable` | the retry runs it again, and the provider acts once |
| calls something that cannot deduplicate, but can be asked | `OneShot` with a `Check` | the retry asks the provider, then replays or runs |
| anything else | `OneShot`, the default | never run again; the caller is told that the outcome is unknown |

For all of them:

- **One run at a time, and none after a stored result.** Duplicates that arrive
  meanwhile wait for the first and get its result. Later ones get the stored
  result. Only a `Repeatable` tool, or one whose `Check` found that nothing
  happened, runs again after an interrupted call.
- **No false answers.** "Executed" and "replayed" mean that the call took effect, or
  that its result was settled by a `Check` or by hand. "Not started" means that this
  call did nothing. "Released" means that its result was not kept and a retry runs
  again: by default, only because the tool said that it did nothing.
- **An old key is refused, not run again.** Keys made with `NewKey` say when they
  were made. Once the record may be gone (`TTL`, 24 hours by default), a retry is
  refused. A key you make up yourself carries no time and would run again:
  `RequireTimedKeys` refuses those.
- **A stalled server cannot overwrite its successor**, because each holder of a key
  gets a higher fence.

It needs one store that all servers share:

| store | for |
|---|---|
| `postgresstore` | servers on several machines; tested on PostgreSQL 14 and 18 |
| `sqlitestore` | servers on one machine |
| `filestore` | one process, without a database; not on Windows, and no `Transactional` tools |
| `NewMemoryStore` | one process; it forgets every key when it stops, and has no transactions |

What it cannot do:

- Lose the store, and the keys are lost. That includes a PostgreSQL failover to a
  replica that had not received the last commits.
- A `Check` that answers "it did not happen" while the first request can still
  arrive at the provider lets the tool act twice. Answer `Unsure` until it cannot.
- The agent has to send the same key again. If it restarts, `StepKey` gives the
  same key for the same step of a run.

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

**Servers killed for real.** A test kills an MCP server with `SIGKILL` at four
points of a call, over HTTP, and a second server gets the retry. Without this
library the tool acts twice. With it:

| tool | killed before the call or after its record | killed just before it acts | killed just after it acts |
|---|---|---|---|
| `Transactional` | 1 effect, success | 1 effect, success | 1 effect, success |
| `Repeatable`, provider takes the key | 1 effect, success | 1 effect, success | 1 effect, success |
| `OneShot` with a `Check` | 1 effect, success | 1 effect, success | 1 effect, success |
| `OneShot` | 1 effect, success | 0 effects, outcome unknown | 1 effect, outcome unknown |

Killing and restarting servers at random, 159 times during 1,320 calls, gave no
second effect and no false answer. The first three tools succeeded every time. Of
the 360 calls to the `OneShot` tool, 6 ended as outcome unknown.

**Every order of steps.** Another test runs two or three attempts at one call in
every order their steps can take, with crashes, stalls and lost commits in
between: 1,015,500 orders, none with a second effect or a false answer.
97 deliberate breaks of the library check that these tests would notice.

**In a published study, against other tools' real code.** A
[study](https://github.com/adamlahbib/mcp-retry-safety-replication) by someone else
runs five MCP retry tools through up to 13 cases, 50 times each. With this library added on
the same machine, `sqlitestore` and `filestore` with a `Scope` were right in 10 of the 11
single-server cases and `postgresstore` in both two-server cases. The call ran twice in one: when
the client makes a new key for each retry, the server cannot tell that it is a retry.
[mcp-tool-idempotency](https://github.com/tripl3tr3s/mcp-tool-idempotency) at its safest
settings scored the same, so this is a tie, not a win
([results](docs/EVALUATION.md#in-a-published-study-with-the-tools-real-code)).

A second comparison runs **models** of six tools: small Go versions of each policy,
written from its source, not their own code. Against those, mcp-idempotency with
`sqlitestore` is clean or honest in every scenario.

**Speed.** Two servers, one PostgreSQL that forces every commit to disk, 16 callers,
and a tool that writes a payment to that database, on an Apple M4 Pro:

| | payments per second |
|---|---:|
| no protection | 2,004 |
| **mcp-idempotency, `Transactional`** | **1,818** |
| [mcp-retry-safe](https://github.com/ogdevhq/mcp-retry-safe) | 662 |
| [mcp-tool-idempotency](https://github.com/tripl3tr3s/mcp-tool-idempotency) | 655 |

The lead comes from committing the payment and its record together, and shrinks on
faster disks. For effects outside the database it is a tie, and some tools are faster
with one caller or without a disk to wait for
([all numbers](docs/EVALUATION.md#speed-beside-the-tools-real-code)).

**Cost of a deduplicated write.** 11 microseconds with `NewMemoryStore`, and 7
milliseconds with `sqlitestore` or `filestore`, most of it two syncs to disk. On a GitHub
runner, `postgresstore` took 0.5 milliseconds, `sqlitestore` 0.8 and `filestore` 0.4.
A read-only call costs nothing measurable.

## Usage

Server:

```go
db, err := sql.Open("pgx", url) // any database/sql driver for PostgreSQL
store, err := postgresstore.New(db, postgresstore.Options{}) // run postgresstore.Schema once first
// or sqlitestore.Open("keys.db"), filestore.Open("keys") or idempotency.NewMemoryStore()

srv := mcp.NewServer(impl, nil)
mcp.AddTool(srv, &mcp.Tool{Name: "transfer"}, transfer)
mcp.AddTool(srv, &mcp.Tool{Name: "charge"}, charge)
mcp.AddTool(srv, &mcp.Tool{Name: "send_mail"}, sendMail)

// Required: the namespace of a key, so tenants cannot collide or read each
// other's results. idempotency.SingleTenant shares one on purpose.
scope := func(ctx context.Context, req *mcp.CallToolRequest) string { return tenantOf(req) }

srv.AddReceivingMiddleware(idempotency.Dedupe(store, idempotency.DedupeOptions{
	Scope: scope,
	Effects: map[string]idempotency.Effect{
		"transfer": idempotency.Transactional,
		"charge":   idempotency.Repeatable,
		// send_mail is OneShot, the default
	},
}))
srv.AddTool(idempotency.StatusTool(store, scope)) // optional: look up a call by its key
```

Inside a handler:

```go
func transfer(ctx context.Context, req *mcp.CallToolRequest, in TransferIn) (*mcp.CallToolResult, TransferOut, error) {
	tx := idempotency.TxFromContext(ctx) // commits with the key; do not end it yourself
	_, err := tx.ExecContext(ctx, `INSERT INTO transfers ...`)
	...
}

func charge(ctx context.Context, req *mcp.CallToolRequest, in ChargeIn) (*mcp.CallToolResult, ChargeOut, error) {
	info, _ := idempotency.InfoFromContext(ctx)
	// info.Key: send it as the provider's idempotency key.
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

// Optional: a key that survives a restart of the agent run. Make runID once
// with idempotency.NewKey and save it with the run.
ctx = idempotency.WithKey(ctx, idempotency.StepKey(runID, "refund-1"))
res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "refund", Arguments: args})

if unknown, ok := errors.AsType[*idempotency.OutcomeUnknownError](err); ok {
	// The refund may or may not have happened. Look it up, or call again
	// with WithKey(ctx, unknown.Key). Never call again with a new key.
}
```

### When an outcome is unknown

- **Let the server find out.** `DedupeOptions.Check` runs when a retry arrives. It
  asks the provider and answers `Happened`, `DidNotHappen` or `Unsure`. Until it is
  sure, the client is told to ask again.
- **Let the caller look.** `StatusTool` adds a read-only tool, `idempotency_status`,
  that returns what became of a call from its key alone, with the SHA-256 digest of
  the result.
- **Settle it by hand.** `ResolveOutcome` records what an operator found out.

`example_test.go` is a complete program.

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
`StepKey(run, step)` gives a stable key for one step of a run, so a restarted
agent sends the same key for the same step, and two intended identical calls in
different steps stay two calls. Keys are not derived from arguments, which would
merge such calls.

## What the server does with a key

| case | answer |
|---|---|
| first call | runs it, renewing the lease while it runs, and keeps the result for `TTL` |
| duplicate while the first runs | waits up to `InFlightWait` for its result, then `-32061` |
| duplicate after it finished | the stored result, with `_meta.idempotency-status: replayed` |
| same key, other tool or arguments | `-32062` conflict |
| holder's lease lapsed (process died) | `OneShot`: `-32063` outcome unknown, or what `Check` finds; `Repeatable`: runs it again |
| handler returned a JSON-RPC error, was cancelled or panicked after it may have acted | `OneShot`: `-32063` outcome unknown, kept for replay; with a `Check`, or `Repeatable`: `-32061`, and the next retry checks or runs it again |
| the same in a `Transactional` tool | rolled back; `-32060`, safe to retry |
| the database did not confirm a commit | `-32061`; the retry finds out |
| no record, and the key is older than `MaxKeyAge` (`TTL` by default) | `-32064`, not run |
| handler returned an error with `_meta.retryable: true` | the result, with status `released`; a retry runs again (see below) |
| call refused before it ran (unknown tool) | the error; the key is released (see below) |
| store failed before running | `-32060` not started, safe to retry |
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
until its context ends, and is then answered as not started.

`filestore` keeps an append-only log in a directory. Calls that wait for the disk
at the same moment share one write and one sync. The oldest file of the log is deleted
once every key in it has expired, so one key that is kept for long keeps all later files.
Keys take about 190 bytes of memory each; results stay on disk. The process has the
directory to itself, so a new version of a server cannot start until the old one has
stopped. If the disk fails, or the log is damaged before its last entry, the store
refuses to work instead of forgetting keys. Damage to the last entry looks like a write
that a crash cut short, and only that entry is dropped.

## Wire contract

| name | value |
|---|---|
| request key | `params._meta["idempotency-key"]`, a string of 1 to 255 bytes |
| result status | `_meta["idempotency-status"]`: `executed`, `replayed`, `released` or `unrecorded` |
| server capability | `capabilities.experimental.idempotency`: `{metaKey, ttlSeconds}` |
| tool mark | `tools/list` tool `_meta.idempotency.dedupe: true` |
| `-32060` | this call did nothing; `data.retryAfterMs` |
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

## Compared with the closest projects

This table comes from reading both, not running them: [AmirK-S/mcp-once](https://github.com/AmirK-S/mcp-once)
(C#, commit 9438c2e) and
[ogdevhq/mcp-retry-safe](https://github.com/ogdevhq/mcp-retry-safe) (TypeScript,
commit cd77972). Most of the ideas in the first rows were theirs before they were here.

| | mcp-idempotency | mcp-once | mcp-retry-safe |
|---|---|---|---|
| replays the result after a lost response; refuses a key reused with other arguments | yes | yes | yes |
| exactly once for tools that write to the store's database | PostgreSQL, SQLite | PostgreSQL | no |
| what a retry does after a crash is chosen per tool | yes | yes | no, it runs again |
| outcome looked up from the key alone, with a digest | yes | no | yes |
| an operator can settle an unknown outcome | yes | yes | no |
| the server asks the provider about an unknown outcome | yes | no | no |
| a retry after the record is gone | refused, with a timed key | records are never deleted | runs again |
| one key covers a call that stops to ask for input | yes | not mentioned | no |
| stores | PostgreSQL, SQLite, files, memory | PostgreSQL | PostgreSQL, Redis, DynamoDB, memory |
| language | Go | C# | TypeScript |

mcp-retry-safe has Redis and DynamoDB, which this library does not. The
[shared contract test](https://github.com/zambodotdev/lost-response-test-contract)
is followed here in shape, with a restart in place of its 24-hour wait; no run is
recorded there.

## Related work

Other tools read for the comparison, at pinned commits (see docs/EVALUATION.md):
[tripl3tr3s/mcp-tool-idempotency](https://github.com/tripl3tr3s/mcp-tool-idempotency) (TypeScript server store),
[krish-shahh/mcp-idempotent](https://github.com/krish-shahh/mcp-idempotent) (TypeScript proxy, derived keys),
[federiconbaez/cortex9-mcp-idempotency-journal](https://github.com/federiconbaez/cortex9-mcp-idempotency-journal) (Rust proxy, on-disk journal),
[AlienatedAliens/epistemic-guard](https://github.com/AlienatedAliens/epistemic-guard) (Python proxy, signed receipts),
[oscarbol09/mcp-redoubt](https://github.com/oscarbol09/mcp-redoubt) (Go proxy, on-disk store),
[cinar/mcp-resile](https://github.com/cinar/mcp-resile) (Go gateway, retries policy-matched tools on 502, 503 and 504),
[finemcp/finemcp](https://github.com/finemcp/finemcp) (Go caching middleware).
Outside MCP, [Ayush-yadav11/agent-recovery-runtime](https://github.com/Ayush-yadav11/agent-recovery-runtime)
(Python, LangGraph) also checks with the outside service when an outcome is unknown.
The key header follows the IETF draft
[The Idempotency-Key HTTP Header Field](https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/);
the canonical JSON for fingerprints is [RFC 8785](https://www.rfc-editor.org/rfc/rfc8785).

## Status

Experimental. Tested with `go test -race ./...` on Go 1.26 and 1.27, PostgreSQL 14
and 18, and go-sdk v1.9.1. The SQLite driver, `modernc.org/sqlite`, needs no cgo and
is compiled in only if you import `sqlitestore`. `postgresstore` brings no driver, and `filestore` needs none.
No licence has been chosen yet.
