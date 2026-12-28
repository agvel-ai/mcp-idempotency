# Evaluation

This document asks two questions about mcp-idempotency and answers them with
measurements anyone can rerun:

1. Under failure, does it keep its promise: a keyed write takes effect at most
   once, and a caller is never told "failed" about a call that may have acted?
2. What does it do that other MCP retry and deduplication tools do not, and
   where is it worse?

Most of it was measured on one machine (Apple M4 Pro, Go 1.27.5, darwin/arm64)
over the SDK's in-memory transport. The killed servers run over HTTP, and
the tests with PostgreSQL ran on GitHub's Linux runners. The study and the speed
comparison ran every tool as a server of its own on the same Mac, PostgreSQL included.
The commands are at the end.

## Method

Each instrument is aimed at a different way to be wrong.

| instrument | what it runs | what it can show |
|---|---|---|
| `cmd/faultbench` | the real library, seeded request drops, lost responses and attempt timeouts | duplicate effects, false failures and unknowns at volume |
| `internal/killtest` | two real MCP servers over HTTP on one store, killed with `SIGKILL`, and a client that retries through a load balancer | what a crash does to each kind of tool, end to end |
| `TestEveryInterleaving` | the real middleware on a simulated store and clock, with two or three attempts at one call | whether any order of their steps, crashes and stalls acts twice or gives a false answer |
| `internal/mutate` | the test suite, on versions of the library with one guarantee broken on purpose | whether the tests would notice |
| `TestCrashPoints` | the real library, with the first attempt's process simulated as dead at each point of a call's life | what a retry does after a crash, per kind of tool |
| `TestRT_*` | 22 attacks from an adversarial review of the first version | that each break stays fixed, or is an accepted, documented limit |
| tests named in the second review below | the breaks a second review found | that each stays fixed |
| `storetest` | any `Store` or `TxStore`: memory, files, SQLite, PostgreSQL 14 and 18 | the store rules the middleware relies on |
| `cmd/rivalbench` | the real library beside Go models of six other tools | how the policies compare on the same faults |
| a published study, run with this library added | the real library beside the real code of five other tools | whether an outside test agrees |
| a load generator | the same tools as servers, 1 or 16 callers | what each costs per call |

The numbers from `cmd/rivalbench` come from **models**, not from the rivals' code. Each model
is a small Go reimplementation of the policy read from the rival's source at a
pinned commit, with file and line references in that tool's file in `cmd/rivalbench`.
A model can be wrong where the source is subtle; each row should be read as "this policy, as read", not as a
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

| effect | handler | crash point | effects | retry is told |
|---|---|---|---:|---|
| `OneShot` (default) | either | before acquire | 1 | executed |
| `OneShot` (default) | either | after acquire, before acting | 0 | outcome unknown |
| `OneShot` (default) | either | after acting, before storing | 1 | outcome unknown |
| `OneShot` (default) | either | after storing | 1 | replayed |
| `Repeatable` | naive | after acquire, before acting | 1 | executed |
| `Repeatable` | naive | after acting, before storing | **2** | executed |
| `Repeatable` | key-aware | after acting, before storing | 1 | executed |

By default nothing ever acts twice, at a price: a call that died before acting is
also reported as outcome unknown, because the server cannot tell the two crashes
apart. A `Check` can, by asking the provider. `Repeatable` removes the false unknown
too, but the bold row shows what happens to a tool that is called repeatable and is
not. `Transactional` has no such row: there is no moment between acting and storing.

### Servers killed for real

`TestKilledAtEachPoint` starts two MCP servers over HTTP on one store, behind a load
balancer. The first kills itself with `SIGKILL` at the given point of its first call.
The client keeps its key and retries, and the second server answers. A provider in
the test process, or a table in the store's database, counts what happened. The
results are the same on SQLite, PostgreSQL 14, PostgreSQL 18 and, for the three tools
it can serve, `filestore`:

| tool | before the claim | before it acts | after it acts | before the response |
|---|---|---|---|---|
| `Transactional` | 1, success | 1, success | 1, success | 1, success |
| `Repeatable`, provider acts once per key | 1, success | 1, success | 1, success | 1, success |
| `OneShot`, `Check` asks the provider | 1, success | 1, success | 1, success | 1, success |
| `OneShot` | 1, success | 0, outcome unknown | 1, outcome unknown | 1, success |

Without the library the same kill after the effect makes each tool act twice
(`TestKilledWithoutLibrary`).

`TestRandomKills` keeps killing and restarting both servers at random moments while 12
callers make 60 calls to each tool ([raw](results/kills.txt)):

| tool | calls | succeeded | outcome unknown | acted twice, or a false answer |
|---|---:|---:|---:|---:|
| `Transactional` | 240 | 240 | 0 | 0 |
| `Repeatable`, provider acts once per key | 360 | 360 | 0 | 0 |
| `OneShot`, `Check` asks the provider | 360 | 360 | 0 | 0 |
| `OneShot` | 360 | 354 | 6 | 0 |

That is six runs: SQLite twice, `filestore` twice (without the `Transactional` tool),
PostgreSQL 14 and PostgreSQL 18, with 159 servers killed.

### Every order of steps

`TestEveryInterleaving` treats each call to the store and each act of the tool as one
step. It runs the attempts in every order those steps can take. At each step an
attempt may also die, stall past its lease, fail after acting, be refused, lose its
caller or lose the answer to its commit, up to the limits in the table. A last retry
follows. After each order it checks that the call acted at most once, that nobody was
told "executed" or "replayed" without an effect, that nobody was told "not started" or
"released" after acting, and that the last retry gets a final answer
([raw](results/orders.txt)):

| tool | attempts before the last retry | most faults | most stalls | orders | last retry: success | last retry: outcome unknown |
|---|---:|---:|---:|---:|---:|---:|
| `OneShot` | 2 | 2 | 1 | 202,824 | 72,352 | 130,472 |
| `OneShot` with a `Check` | 2 | 2 | 1 | 336,186 | 336,186 | 0 |
| `Repeatable` | 2 | 1 | 1 | 92,184 | 92,184 | 0 |
| `Transactional` | 2 | 3 | 2 | 287,160 | 287,160 | 0 |
| `OneShot` | 3 | 1 | 0 | 4,992 | 3,468 | 1,524 |
| `OneShot` with a `Check` | 3 | 1 | 0 | 6,858 | 6,858 | 0 |
| `Repeatable` | 3 | 1 | 0 | 7,464 | 7,464 | 0 |
| `Transactional` | 3 | 1 | 1 | 77,832 | 77,832 | 0 |

That is 1,015,500 orders. None acted twice or gave a false answer.

This covers the middleware's logic, not the databases: `storetest` and the killed
servers do that.

### Would the tests notice?

`internal/mutate` breaks 97 guarantees one at a time, for example by letting
a stale holder finish or by committing a failed tool's writes, and runs the tests
that should fail. All of them do ([list](results/mutations.md)).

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
| mcp-resile (retry policy on writes) | 211 dup, 11 false fail | 1000 dup | 377 dup, 25 false fail | 116 dup, 4 false fail | 116 dup, 4 false fail | clean | clean | clean |
| **mcp-idempotency** (Scope by tenant, defaults) | clean | clean | 300 unknown | 120 dup | 102 unknown | 1000 refused | clean | clean |
| mcp-idempotency, `Repeatable` with a tool that is not | clean | clean | 413 dup | 120 dup | 102 dup, 12 unknown | 1000 refused | clean | clean |
| mcp-idempotency, SingleTenant on a shared server | clean | clean | 300 unknown | 120 dup | 102 unknown | 1000 refused | 1000 wrong | clean |
| **mcp-idempotency, `sqlitestore`** (Scope by tenant, defaults) | clean | clean | 300 unknown | 102 unknown | 102 unknown | 1000 refused | clean | clean |
| ogdevhq/mcp-retry-safe | clean | clean | 413 dup | 120 dup | 111 dup | 1000 refused | clean | clean |
| tripl3tr3s, safest settings + keyed resend | clean | clean | 300 unknown | 120 dup | 99 unknown | 1000 refused | clean | clean |
| tripl3tr3s defaults + keyed resend | clean | clean | 413 dup | 120 dup | 99 unknown | 1000 refused | clean | clean |
| krish-shahh/mcp-idempotent + blind client | clean | clean | 300 false fail | 120 dup | 99 unknown | 1000 wrong | 1000 wrong | 1000 wrong |
| oscarbol09/mcp-redoubt (replay) + blind client | clean | 1000 false fail | 413 dup | 99 false fail | 99 false fail | clean | clean | 1000 wrong |
| finemcp cache + blind client | clean | clean | 413 dup | 120 dup | 120 dup | clean | clean | 1000 wrong |

### Beside the closest projects

This table comes from reading all three. mcp-retry-safe (commit cd77972) and
mcp-tool-idempotency (commit 8c6ccc4) are also modelled above, and their real code runs in
the study below. [mcp-once](https://github.com/AmirK-S/mcp-once)
(C#, commit 9438c2e) was neither modelled nor run: its three effect classes give the same
answers as `Transactional`, `Repeatable` and `OneShot` in its own published crash
table, which was made by killing real servers on PostgreSQL. Most of the ideas in the
first rows were theirs before they were here.

| | mcp-idempotency | mcp-once | mcp-retry-safe | mcp-tool-idempotency |
|---|---|---|---|---|
| replays the result after a lost response; refuses a key reused with other arguments | yes | yes | yes | yes |
| exactly once for tools that write to the store's database | PostgreSQL, SQLite | PostgreSQL | no | no |
| what a retry does after a crash is chosen per tool | yes | yes | no, it runs again | per store: it runs again, or with `onLeaseExpired: 'uncertain'` the key is blocked |
| outcome looked up from the key alone, with a digest | yes | no | yes | no |
| an operator can settle an unknown outcome | yes | yes | no | can clear the key |
| the server asks the provider about an unknown outcome | yes | no | no | no |
| a retry after the record is gone | refused, with a timed key | records are never deleted | runs again | runs again |
| one key covers a call that stops to ask for input | yes | not mentioned | no | not mentioned |
| stores | PostgreSQL, SQLite, files, memory | PostgreSQL | PostgreSQL, Redis, DynamoDB, memory | PostgreSQL, memory |
| language | Go | C# | TypeScript | TypeScript |

### In a published study, with the tools' real code

[Deduplication Is Not Intent](https://github.com/adamlahbib/mcp-retry-safety-replication)
(commit fe3b87c) is somebody else's study. It runs the real code of five MCP retry tools
through up to 13 cases, 50 times each, and checks what really happened against what the
client was told. Here all of it was run again with mcp-idempotency added: 14,950 runs on
28 December 2026 ([raw](results/retry-study.txt)).

Each result below was the same in all 50 runs, apart from two epistemic-guard runs explained further down. The single-server cases were repeated with
random timing, with the same result.

| one server, durable store | gave a wrong result without saying so |
|---|---|
| **mcp-idempotency, `sqlitestore` or `filestore`, Scope by user** | new key on each retry |
| mcp-tool-idempotency, safest settings, scoped by user | new key on each retry |
| cortex9-mcp-idempotency-journal, a session per user | new key on each retry |
| mcp-idempotency, `sqlitestore`, SingleTenant | new key on each retry; two users with one key |
| epistemic-guard | new key on each retry; two users with one key |
| mcp-retry-safe, scoped by user | new key on each retry; crash after the effect |
| mcp-idempotent, keys derived from the call | crash after the effect; restart; deliberate repeat; another user's change in between; reworded retry |

| two servers, one PostgreSQL | gave a wrong result without saying so |
|---|---|
| **mcp-idempotency, `postgresstore`** | none |
| mcp-tool-idempotency, safest settings | none |
| mcp-tool-idempotency, defaults | server stalled past its lease |
| mcp-retry-safe | server stalled past its lease |

So this library ties with two others on one server, and with one on two. It does not
beat them here. The study does not test what sets this library apart: late retries, writes
that commit with their record, and asking the provider about an unknown outcome.

What to know before relying on it:

- The author of this library ran it. The expected results were written down first, and all came out.
- The study tests scoping only with two users who share a key, so the scoped rows for
  the other tools combine that case with their unscoped runs of the rest. The scoped
  mcp-idempotency row ran every case, with each store.
- The other tools' results match the published ones in all 209 cells, after one
  correction. Two epistemic-guard cells lost one run each because another program held the
  TCP port the study picked. Both cells were rerun, 50 times each, and came out as published.
- For the stalled server, the study blocks Node's event loop. That does not stop Go from
  renewing a lease, so here the whole process was stopped for the same 3 seconds.
- The adapter is not in this repository: it follows the study's mock server, and the
  study has no licence.
- mcp-retry-safe is at bbff6e7 there, not at the commit modelled above. mcp-once is not in the study.

### Speed, beside the tools' real code

The tools from that study under load, each server behind the same load generator, on an
Apple M4 Pro. The library runs on Go, the others on Node, Rust or Python, so part of any
difference is the language. A run counts only if every new key ran the tool exactly once.
Medians of 5 runs, new calls per second ([raw](results/speed.txt), with latency, repeats
and memory):

| records and effects, forced to disk | callers | mcp-idempotency | mcp-retry-safe | mcp-tool-idempotency | cortex9 |
|---|---:|---:|---:|---:|---:|
| two servers, the tool writes to the same PostgreSQL | 16 | **1,818** (`Transactional`) | 662 | 655 | |
| | 1 | **218** | 75 | 76 | |
| two servers, PostgreSQL, the tool acts elsewhere | 16 | 1,012 | 995 | 979 | |
| | 1 | 124 | 104 | 112 | |
| one server, local files | 16 | **1,612** (`filestore`) | | | 244 |
| | 1 | 128 | | | **242** |

- **Why the first row differs:** `Transactional` commits the tool's row and its record
  together. The others commit three times: the claim, the row, the result. Without any
  layer the same Go server does 2,004 a second.
- **Why the last two differ:** cortex9 syncs once per call and one call after another.
  `filestore` syncs twice per call, the second time so that a result survives a power
  cut, but callers who wait at the same moment share a sync.
- **Memory:** two servers on PostgreSQL took 52 to 57 MB with this library, and 220 to 359 MB
  with the two others.

Slower than others:

| | callers | mcp-idempotency | fastest other tool |
|---|---:|---:|---:|
| one caller, local files, forced to disk | 1 | 128 | 242 (cortex9) |
| repeats answered from local files | 16 | 59,829 | 153,452 (cortex9, which answers in front of the server) |
| PostgreSQL that does not wait for the disk, the tool writes to it too | 16 | 15,945 (`OneShot`) | 18,926 (mcp-retry-safe) |
| memory only | 16 | 58,384 | 98,367 (mcp-tool-idempotency) |

The first table comes from a disk that takes 4 ms to sync. The faster the disk, the
smaller the lead: with syncs that cost almost nothing, `Transactional` fell behind
(14,069 against 18,926). cortex9 was patched to wait for the disk on macOS, as it does on
Linux. mcp-once also commits effect and record together, and was not measured.

## Verdict

**Where it is better.** Of the MCP tools read here (cortex9-mcp-idempotency-journal and
epistemic-guard were run, not read closely), it is the only one that asks the
provider about an unknown outcome, that refuses a key whose record is gone instead of
running it again or keeping records for good, and whose key also covers a call that
stops to ask for input. It is also the only one that offers exactly-once writes on
SQLite as well as PostgreSQL. With `sqlitestore` it is clean or honest in every
scenario of the `rivalbench` table.

**Where it is equal.** In the published study it ties with mcp-tool-idempotency at its
safest settings, and on one server with cortex9-mcp-idempotency-journal. mcp-once gives
the same guarantees across a crash, for tools that write to PostgreSQL, forward a key
or can do neither. mcp-retry-safe also looks up
an outcome by its key with a digest. In scenarios a, b, e and g the careful rivals are
as clean. Nothing here beats a tool that already deduplicates by a natural key.

**Where it is worse.**

- There is no Redis or DynamoDB store. mcp-retry-safe has both.
- A single caller waits for two syncs per call where cortex9 waits for one, and some tools
  are faster when nothing waits for a disk ([above](#speed-beside-the-tools-real-code)).
- mcp-retry-safe prepared a server for recorded runs of the shared lost-response
  contract. Here the contract is only followed in shape (`TestLostResponseContract`),
  with a restart in place of its 24-hour wait.
- `MemoryStore` forgets every key on a restart, so a retry after a crash runs again
  (d1).
- The default reports some calls as outcome unknown that never acted.

**What it does not promise.** At most one run per key, per scope, for as long as the
key's record lives, when every server shares one linearizable store. A retry that comes
later is refused if its key says when it was made, and runs again if not. A PostgreSQL
failover that loses committed transactions loses keys with them. A `Check` that rules a
call out while its request is still travelling lets the tool act twice.

## Adversarial review

A separate review attacked the first version and wrote a failing test for each
break it found. All 22 are kept, as the tests named `TestRT_*`.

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
| 11 | keys whose holder vanished were never swept | a vanished holder's key is swept after `TTL` |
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

A third review attacked the library again once it had effects, transactions and
PostgreSQL, and then attacked the fixes.

| break | now | test |
|---|---|---|
| a `Transactional` success that `Cache` declined was rolled back and called "executed" | committed; a retry gets `-32065` | `TestTransactionalTool` |
| a call stalled after it took its key and before its tool ran; a `Check` rightly found nothing, the retry ran, and then the stalled call ran too | the lease is renewed right before the tool, or the call gives up | `TestStallBeforeTool`, `TestEveryInterleaving` |
| while the store was out of reach, a handler went on past its lease | cancelled when the lease must have ended | `TestStoreOutageCancelsHandler` |
| after `TTL` was raised, old keys were good again | `MaxKeyAge` | `TestOldKeyIsNotRunAgain` |
| settling an outcome by hand could shorten how long the key was remembered | the record keeps its time | `storetest` |
| PostgreSQL committed a claim but the answer was lost: the key stayed held by nobody | the store finds out, for up to 5 seconds | `TestLostAnswerToCommit` |
| a flow that asks for input, started over after a later round had vanished, was told "in progress" for the whole `TTL` | the new call takes the round over | `TestInputFlowStartedOver` |
| a tool that committed its transaction itself and then failed was reported as rolled back | outcome unknown | `TestTransactionalTool`, `storetest` |
| a result that said "nothing done, try again" was marked "executed" | marked `released` | `TestEveryInterleaving` |
| the second run of a `Repeatable` tool said "nothing done", which freed the key although the first run had acted | the key stays taken | `TestPartialFailure` |
| the store failed just before the tool ran: the key was kept for a call that never ran | the key is given back | `TestStoreFailsBeforeTool` |

A fourth review attacked the library after it was made faster, and then attacked the
fixes. Most of these breaks came with the changes for speed.

| break | now | test |
|---|---|---|
| the connection failed during a claim, the claim was made again, and another server had taken the key in between: both ran the tool | what the second claim finds is the answer | `TestKeyTakenAfterBadConnection` |
| a retry took over the key of a vanished call and then gave up; the key was freed, so the next retry ran the tool without knowing of the vanished call | the key keeps its trace | `TestAcquireEndsWithContext` |
| PostgreSQL's `Acquire` went on for up to 5 seconds after its caller had given up | it returns at once, and what it took is given back later | `TestAcquireEndsWithContext` |
| on a partitioned table, clearing old keys deleted finished ones in other partitions | rows are deleted by key | `TestSweepOfPartitions` |
| a duplicate of a `Transactional` call on SQLite was told of its commit before the disk had it | it waits for the disk too | `TestDuplicateOfTransactionWaitsForSync` |
| after a failed sync to disk, `Transactional` tools still ran | refused, like all others | `TestFailedSyncIsFinal` |
| one change that failed took others in its SQLite transaction with it | each is tried again on its own | `TestOneChangeFailsAlone` |
| fingerprinting a long text cost the square of its line breaks: 12 seconds for 1 MB | time grows with length only | `TestManyEscapes` |
| after a lost connection, some drivers report that nothing was sent when it was, which left a key held by nobody | the store finds out | `TestBadConnection` |
| with a stricter default isolation level in PostgreSQL, calls that met failed | the store asks for the level it needs | `TestStrictDefaultIsolation` |

A fifth review attacked `filestore` and the code it shares with `sqlitestore`, and then
attacked the fixes. None of this was ever released.

| break | now | test |
|---|---|---|
| a server was killed between a write and its sync, and the next one told callers what it found; a power cut then lost it, or left a log that was refused as damaged | what is found is synced before it is used | `TestPowerCut` |
| the same with a file of the log that was being deleted: the next start could find a gap | the directory is synced first | `TestKilledWhileDeleting` |
| a new directory could be lost in a power cut if the server was killed right after making it | the next start syncs its parent | `TestNewDirectoryLasts` |
| two callers could both settle the same unknown outcome, and the second overwrote the first | the second is refused | `TestStoreInManyFiles` |
| a call that had just got its key was refused because the store was closing, and the key stayed taken (`sqlitestore` too) | it is told that it has the key | `TestCloseDuringCalls`, `TestCloseWhileWaiting` |
| `Lookup` told of a key before the disk had it | it waits for the disk | `TestLookupWaitsForTheDisk` |
| the store refused to start in a directory made by someone else, under one it cannot read | it starts | `TestUnreadableParent` |

One finding is documented instead of fixed: if you change a tool's effect, calls that
vanished before are treated by the new one.

## Related work

Other tools read for the comparison, at pinned commits:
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

## Caveats

- Rival rows from `rivalbench` are models of their policies, not runs of their code. Only
  the five tools in the published study were run.
- All tables but those of the killed servers, the study and the speed comparison use the
  SDK's in-memory transport. All of them ran on one machine, so there is no real
  network latency. The slow-handler and rival tables depend on timing as well as on seeds.
- The volumes are small (240 to 5,000 calls per row). They show which
  failures a policy allows, not how often they happen in production.
- Times in `rivalbench` are scaled 1:100 so the run takes minutes. Disk writes
  are not scaled, so the SQLite row waits for its disk 100 times longer,
  relative to its timeouts, than a real server would. While another program kept
  the machine busy, some of its 2,000 calls in scenario b ended as outcome unknown:
  8 in [this run](results/rivalbench-busy.txt), and more in another.
- Killing a server was tested. Cutting the power was not, and neither was failing over
  a PostgreSQL cluster.
- Go 1.26 and 1.27 can freeze a server that reads its requests from stdin for up to a
  minute, with or without this library ([golang/go#81759](https://github.com/golang/go/issues/81759)).
  It happened once in the speed comparison. A client that gives up and retries with the
  same key is still safe. The fix is in Go's main branch, and had not reached 1.26.12 or
  1.27.5.

## Reproduce

```
go test -race ./...                       # with IDEMPOTENCY_TEST_POSTGRES=postgres://... for PostgreSQL
go test -run 'Kill' -v ./internal/killtest
EXPLORE=full go test -run TestEveryInterleaving -v .
go run ./internal/mutate
go test -run TestCrashPoints -v .
go run ./cmd/faultbench -orders 1000 -seeds 5
go run ./cmd/faultbench -orders 600 -seeds 3 -drop 0 -lose 0 -slow 20ms -timeout 10ms
go run ./cmd/rivalbench -seeds 5 -n 200
go test -run '^$' -bench . -benchtime 2000x . ./filestore ./sqlitestore ./postgresstore
```
