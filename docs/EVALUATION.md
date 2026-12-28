# Evaluation

This document asks two questions about mcp-idempotency and answers them with
measurements anyone can rerun:

1. Under failure, does it keep its promise: a keyed write takes effect at most
   once, and a caller is never told "failed" about a call that may have acted?
2. What does it do that other MCP retry and deduplication tools do not, and
   where is it worse?

Everything here was measured on one machine (Apple M4 Pro, Go 1.27.5,
darwin/arm64) over the SDK's in-memory transport. The commands are at the end.

## Method

Seven instruments, each aimed at a different way to be wrong.

| instrument | what it runs | what it can show |
|---|---|---|
| `cmd/faultbench` | the real library, seeded request drops, lost responses and attempt timeouts | duplicate effects, false failures and unknowns at volume |
| `TestCrashPoints` | the real library, with the first attempt's process killed at each point of a call's life | what a retry does after a crash, per takeover policy and handler kind |
| `TestKilledProcess` in `sqlitestore` | the real library in a separate process, killed after its handler acted | whether a new process on the same file still knows the key |
| `regression_test.go` | 22 attacks from an adversarial review of the first version | that each break stays fixed, or is an accepted, documented limit |
| tests named in the second review below | the breaks a second review found | that each stays fixed |
| `storetest` | any `Store` implementation | the store rules the middleware relies on |
| `cmd/rivalbench` | the real library beside Go models of six other tools | how the policies compare on the same faults |

The rival numbers come from **models**, not from the rivals' code. Each model
is a small Go reimplementation of the policy read from the rival's source at a
pinned commit, with file and line references in `cmd/rivalbench/servers.go`
and `clients.go`. Running the rivals themselves would mean installing their
dependencies, which this evaluation did not do. A model can be wrong where the
source is subtle; each row should be read as "this policy, as read", not as a
verdict on the project.

Rivals, at the commits read:

| project | language | kind | commit |
|---|---|---|---|
| [ogdevhq/mcp-retry-safe](https://github.com/ogdevhq/mcp-retry-safe) | TypeScript | client retry and server dedupe | cd779729 |
| [tripl3tr3s/mcp-tool-idempotency](https://github.com/tripl3tr3s/mcp-tool-idempotency) | TypeScript | server-side store, wired in by the tool author | 8c6ccc49 |
| [krish-shahh/mcp-idempotent](https://github.com/krish-shahh/mcp-idempotent) | TypeScript | proxy that derives keys | 17bb541c |
| [oscarbol09/mcp-redoubt](https://github.com/oscarbol09/mcp-redoubt) | Go | proxy with an on-disk store | ce4d5ecf |
| [cinar/mcp-resile](https://github.com/cinar/mcp-resile) | Go | gateway with retry policies | 8a93c804 |
| [finemcp/finemcp](https://github.com/finemcp/finemcp) | Go | caching middleware | f0db81ca |

Two more were found and not modelled: KeelStack-me/guard and
yfggg/spring-mcp-settlement-guard.

## Results

### Network faults

1,000 orders, seeds 1 to 5, 10% of requests dropped before the server, 20% of
responses lost after it ran the call
([raw](results/faultbench-network.txt)):

| strategy | succeeded | outcome unknown | other errors | orders charged | duplicate charges |
|---|---:|---:|---:|---:|---:|
| no retry | 72.1% | 0.0% | 27.9% | 89.8% | 0 |
| blind retry | 100.0% | 0.0% | 0.0% | 100.0% | 1230 |
| keys, server without Dedupe | 72.1% | 27.9% | 0.0% | 89.8% | 0 |
| keys + Dedupe | 100.0% | 0.0% | 0.0% | 100.0% | 0 |
| blind retry, tool deduplicates by order id | 100.0% | 0.0% | 0.0% | 100.0% | 0 |

The last row matters as much as the fourth. A tool whose backend already
deduplicates by a natural key (an order id, a payment intent) gets the same
result from blind retries. This library earns its place for tools that have no
such key, or whose key the agent cannot know in advance.

### Attempts that time out while the handler is still writing

600 orders, seeds 1 to 3, every third charge 20 ms slower than a 10 ms attempt
timeout ([raw](results/faultbench-timeouts.txt)):

| strategy | succeeded | outcome unknown | other errors | duplicate charges |
|---|---:|---:|---:|---:|
| no retry | 66.7% | 0.0% | 33.3% | 0 |
| blind retry | 66.7% | 33.3% | 0.0% | 4200 |
| keys + Dedupe | 66.7% | 33.3% | 0.0% | 0 |

No strategy can finish a call that always outlives its timeout. What differs is
the damage: blind retries charge 4,200 extra times, and no retry tells the agent
that 600 charges which went through had failed. With keys and `Dedupe`, the
interrupted calls are reported as outcome unknown, with their keys, and nothing
runs twice.

### Crash points

The first attempt's process is killed at each point of a call's life, its lease
lapses, and the same key is sent again ([raw](results/crashpoints.txt)). A
"key-aware" handler passes the key to its backend, which acts once per key.

| policy | handler | crash point | effects | retry is told |
|---|---|---|---:|---|
| unknown (default) | either | before acquire | 1 | executed |
| unknown (default) | either | after acquire, before acting | 0 | outcome unknown |
| unknown (default) | either | after acting, before storing | 1 | outcome unknown |
| unknown (default) | either | after storing | 1 | replayed |
| rerun | naive | after acquire, before acting | 1 | executed |
| rerun | naive | after acting, before storing | **2** | executed |
| rerun | key-aware | after acting, before storing | 1 | executed |

With the default policy nothing ever acts twice, at a price: a call that died
before acting is also reported as outcome unknown, because the server cannot
tell the two crashes apart. `TakeoverRerun` removes that false unknown and is
safe only for handlers that check their backend first, or write through the key
or `CallInfo.Fence`.

The crash in that table is simulated on a store that outlives it.
`TestKilledProcess` uses a real one: a process with `sqlitestore` finishes one
call, acts on a second and is killed. A new process on the same file replays the
first, answers outcome unknown for the second, and each effect happened once.

### Against other tools

200 jobs, seeds 1 to 5, times scaled 1:100 ([raw](results/rivalbench.txt)).
Each cell lists what went wrong; "clean" means every call succeeded with
exactly one effect and the right result. "refused" in scenario e is the right
answer: a key reused with other arguments is a client bug.

Scenarios: **a** 10% drops and 20% lost responses; **b** two concurrent calls
with one key; **c** an attempt timeout shorter than the handler for 30% of
calls; **d1** a crash after the effect, with the tool's default store
(`MemoryStore` for the first three mcp-idempotency rows); **d2** the same with a
store that outlives the crash, simulated for every row but the SQLite one; **e** a key reused with other arguments; **f**
two tenants using the same key; **g** two intended, identical calls.

| strategy | a | b | c | d1 | d2 | e | f | g |
|---|---|---|---|---|---|---|---|---|
| no retry | 165 false fail, 109 failed | 1000 dup | 300 false fail | 104 false fail | 104 false fail | clean | clean | clean |
| blind retry | 222 dup | 1000 dup | 413 dup | 120 dup | 120 dup | clean | clean | clean |
| mcp-resile (retry policy on writes) | 206 dup, 16 false fail | 1000 dup | 383 dup, 21 false fail | 116 dup, 4 false fail | 116 dup, 4 false fail | clean | clean | clean |
| **mcp-idempotency** (Scope by tenant, defaults) | clean | clean | 300 unknown | 120 dup | 102 unknown | 1000 refused | clean | clean |
| mcp-idempotency, TakeoverRerun | clean | clean | 300 unknown | 120 dup | 102 dup, 12 unknown | 1000 refused | clean | clean |
| mcp-idempotency, SingleTenant on a shared server | clean | clean | 300 unknown | 120 dup | 102 unknown | 1000 refused | 1000 wrong | clean |
| **mcp-idempotency, `sqlitestore`** (Scope by tenant, defaults) | clean | clean | 335 unknown | 102 unknown | 102 unknown | 1000 refused | clean | clean |
| ogdevhq/mcp-retry-safe | clean | clean | 413 dup | 120 dup | 111 dup | 1000 refused | clean | clean |
| tripl3tr3s, safest settings + keyed resend | clean | clean | 299 unknown, 1 false fail | 120 dup | 99 unknown | 1000 refused | clean | clean |
| tripl3tr3s defaults + keyed resend | clean | clean | 413 dup | 120 dup | 99 unknown | 1000 refused | clean | clean |
| krish-shahh/mcp-idempotent + blind client | clean | clean | 300 false fail | 120 dup | 99 unknown | 1000 wrong | 1000 wrong | 1000 wrong |
| oscarbol09/mcp-redoubt (replay) + blind client | clean | 1000 false fail | 413 dup | 99 false fail | 99 false fail | clean | clean | 1000 wrong |
| finemcp cache + blind client | clean | clean | 413 dup | 120 dup | 120 dup | clean | clean | 1000 wrong |

## Verdict

**Where it is better.** With its defaults and `sqlitestore`, mcp-idempotency is
clean or honest in every scenario. With `MemoryStore` it is so in every one
except d1. Only one modelled rival comes close: tripl3tr3s's store, and only
with four non-default settings (an in-flight wait, "uncertain" on lease expiry,
aborted runs not retryable, request verification), a durable store and a client
that the tool author writes. With its defaults that store duplicates 413 times
in scenario c. mcp-idempotency is also the only tool compared here that ships both halves, client retry and server deduplication, as in-process middleware
for the official Go SDK, with a wire contract between them: error codes for
in progress, conflict, outcome unknown, not started and result not kept, and a
per-tool mark in tools/list. On top of that it gives each holder a fence and
cancels a handler whose key was taken over, and it ships a conformance suite
for stores.

**Where it is equal.** In scenarios a, b, e and g the careful rivals are as
clean. Nothing here beats a tool that already deduplicates by a natural key.

**Where it is worse.** `MemoryStore` forgets every key on a restart, so a retry
after a crash runs again (d1), where mcp-redoubt's on-disk store does not.
`sqlitestore` closes that gap at a price: two synced writes, about 8 ms a call
here, and one machine, because SQLite's locks need a local disk. Replicas on
several machines need a `Store` on a shared database, which this library leaves
to the user; `storetest` checks one. And the default takeover policy reports
some calls as outcome unknown that never acted (the crash table above).

**What it does not promise.** At most one run per key, per scope, for as long
as the key's record lives (`TTL`, 24 hours by default), when every replica
shares one linearizable store. A retry after the TTL runs again. The effect
itself happens exactly once only if the handler's write commits together with
the store's record, or the handler passes the key or fence to a backend that
deduplicates.

## Adversarial review

A separate review attacked the first version and wrote a failing test for each
break it found. All 22 are kept in `regression_test.go`.

| # | break in the first version | now |
|---:|---|---|
| 1 | a lease that lapsed while the handler ran let a duplicate run too | holder fenced, handler cancelled with `ErrLeaseLost`, takeover reports outcome unknown |
| 2 | a failed store write returned "executed", and a retry ran again | result marked `unrecorded`; retries see the lease and then outcome unknown |
| 3 | a plain handler error reached the caller as a final failure | caller gets outcome unknown |
| 4 | the capability could be advertised without installing `Dedupe` | the middleware advertises itself |
| 5 | any result echoing a status taught the client to trust the server | trust comes only from the tools/list mark |
| 6 | two replicas with separate stores both ran | accepted limit: replicas must share a store (documented, test skipped) |
| 7 | an empty scope fell through to the bare key, across tenants | empty scope refused; scope always prefixed |
| 8 | default options shared one namespace across callers | `Scope` is required; `SingleTenant` is explicit |
| 9 | setting `_meta` changed the handler's own result, leaking the key | results copied first |
| 10 | the same, as a data race | fixed with 9 |
| 11 | keys whose holder vanished were never swept | expiry heap with `LapsedRetention` |
| 12 | stored results had no size bound | `MaxResultBytes`, `MaxEntries`, `ErrStoreFull` |
| 13 | a retry after the TTL ran again silently | accepted limit, documented (test skipped) |
| 14 | keys derived from arguments swallowed an intended second call | `StepKey(run, step)` |
| 15 | replay changed numbers and key order | structuredContent and `_meta` replayed as stored |
| 16 | a cancelled handler that said it did nothing still wedged its key | a retryable result releases the key, cancelled or not |
| 17 | a store outage before running was reported as outcome unknown | -32060 not started, retried by the client |
| 18 | a non-string key bypassed deduplication | refused as invalid params |
| 19 | the fingerprint ignored input responses and request state | continuations fingerprint their state |
| 20 | a task-style result released the key | recorded as run, result not kept |
| 21 | a holder finishing just after its lease lapsed lost its result | a holder keeps its key until someone takes it over |
| 22 | replayed wire bytes differed from the first answer | fixed with 15 |

A second review attacked the library again once it had `sqlitestore`.

| break | now | test |
|---|---|---|
| a tool that acted and then returned a JSON-RPC error, its own or one from a server it had called, released its key, and every retry ran it again | outcome unknown, unless the error is a bare refusal | `TestJSONRPCErrorFromHandler` |
| after a lost response, an error on the retry ("the call was not run") was passed on as the answer to the call | outcome unknown, with the key | `TestLateErrorDoesNotSettleEarlierAttempt` |
| a failed `Release` was ignored | retried, then reported as `unrecorded`, or as outcome unknown if the tool had asked for input | `TestReleaseFailure`, `TestReleaseFailureAfterInputRequest` |
| processes opening a new SQLite file at once: some failed with "database is locked" | they wait for each other | `TestConcurrentFirstOpen` |
| waiting for another process's lock on the file ignored the call's context | the wait ends with the context | `TestWaitForLockEndsWithContext` |
| a lease or TTL started before the wait for that lock, so a short one could end before it was written | it starts when it is written | `TestTimesStartUnderLock` |
| a path that is a link to nothing gave a database readable by everyone | refused | `TestFilesArePrivate` |
| a `MemoryStore` made without `NewMemoryStore` panicked | the zero value works | `TestMemoryStoreZeroValue` |
| `Fingerprint` ignored text after the JSON value | refused | `TestTrailingData` |

## Caveats

- Rival rows are models of their policies, not runs of their code.
- All runs use the SDK's in-memory transport on one machine, so there is no
  real network latency, and the slow-handler and rival tables depend on timing
  as well as on seeds.
- The volumes are small (1,000 to 5,000 calls per row). They show which
  failures a policy allows, not how often they happen in production.
- Times in `rivalbench` are scaled 1:100 so the run takes minutes. Disk writes
  are not scaled, so the SQLite row waits for its disk 100 times longer,
  relative to its timeouts, than a real server would.
- Killing a process was tested. Cutting the power was not.

## Reproduce

```
go test -race ./...
go test -run TestCrashPoints -v .
go run ./cmd/faultbench -orders 1000 -seeds 5
go run ./cmd/faultbench -orders 600 -seeds 3 -drop 0 -lose 0 -slow 20ms -timeout 10ms
go run ./cmd/rivalbench -seeds 5 -n 200
go test -run '^$' -bench . . ./sqlitestore
```
