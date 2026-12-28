# mcp-idempotency

Go middleware for the official MCP SDK: `Retry` on the client, `Dedupe` on the
server, so that a retried tool call does not act twice.

## Build and test

Go 1.26 or later. CI runs 1.26 and 1.27.

```sh
export IDEMPOTENCY_TEST_POSTGRES='postgres://postgres:test@localhost:5432/postgres'  # a throwaway database
go vet ./...
go test -race -count=1 ./...
EXPLORE=full go test -count=1 -run TestEveryInterleaving .
go test -count=1 -run 'Kill|Contract' ./internal/killtest
go run ./internal/mutate
gofmt -l .   # prints nothing
go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
go run golang.org/x/vuln/cmd/govulncheck@v1.11.0 ./...
```

`go test ./...` is the quick check while you work. The rest is what CI runs.

## Never break

- While the holder of a key renews its lease, no other call runs it. A stored
  result is not run again while it is kept (`TTL`).
- A `OneShot` call whose process died or stalled is not run again, unless
  `Check` or an operator finds that it did nothing.
- No false answers. `executed` and `replayed` carry the answer of a run that took
  place, or what `Check` or an operator settled. "Not started" (`-32060`) means
  that this call did nothing. A call that was cut short is "unknown" or "in
  progress", never a plain failure.
- `Scope` is required. No caller reads or collides with another scope's keys.
- A holder that stalled cannot overwrite its successor (fences).
- A durable store records a claim before the tool runs, and a result before the
  caller gets it, or the result says `unrecorded`.
- The wire contract in `docs/REFERENCE.md` (`_meta` names, statuses, error codes) is
  public. So is the `Store` interface: every store passes `storetest`.

## Where things are

| path | what |
|---|---|
| `server.go`, `call.go`, `tx.go` | `Dedupe` and its options, one keyed call from start to end, `Transactional` calls |
| `renewal.go`, `result.go` | keeping a lease alive, storing and replaying results |
| `client.go` | `Retry` |
| `keys.go`, `errors.go`, `status.go` | keys and fingerprints, error codes, `StatusTool`, `ResolveOutcome` |
| `store.go`, `memory.go`, `storetest/` | the `Store` and `TxStore` interfaces, `MemoryStore`, the conformance suite |
| `postgresstore/`, `sqlitestore/`, `filestore/` | the durable stores |
| `internal/jcs`, `internal/onesync`, `internal/sqltx` | canonical JSON, shared disk syncs, shared SQL transactions |
| `internal/killtest`, `internal/mutate` | real kills, deliberate breaks |
| `x_test.go`, `helper_test.go` | the tests of `x.go`, what several test files of a package share |
| `docs/REFERENCE.md` | handlers, client and server behaviour, the wire contract |
| `docs/EVALUATION.md`, `docs/results/` | what has been measured, and the raw output |
| `skills/mcp-idempotency/` | the skill for people who use the library |

## Traps

- Without `IDEMPOTENCY_TEST_POSTGRES`, PostgreSQL tests are skipped and the run
  still passes. `internal/mutate` then leaves its PostgreSQL mutants out too.
- `internal/mutate` matches exact source text. Change a line that a mutant
  quotes and the job fails with `NOT TRIED`: update that mutant.
- Without `EXPLORE=full`, `TestEveryInterleaving` tries fewer orders and skips
  the three-attempt cases.
- `filestore` does not build on Windows.

## Changes

- The tests of `x.go` go in `x_test.go`, and what several of them share in
  `helper_test.go`. Add no other test files.
- A behaviour change comes with a test that fails without it. A new guarantee
  also gets a mutant in `internal/mutate`.
- Numbers in `README.md` and `docs/EVALUATION.md` come from runs saved in
  `docs/results/`. Do not edit them by hand, and claim nothing else.
- A change that a user would notice goes in `CHANGELOG.md`, and in
  `skills/mcp-idempotency/SKILL.md` if it changes how to use the library.
- Commits follow Conventional Commits.
