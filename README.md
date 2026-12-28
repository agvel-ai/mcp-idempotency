<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/header-dark.webp">
  <img src="docs/assets/header-light.webp" alt="mcp-idempotency: payment retries for AI agents, over MCP. A card reader answers an agent's retried charge with Already paid, charged once.">
</picture>

<p align="center">
  <b>Your agent retries. Your customer pays once.</b><br>
  Middleware for the official MCP Go SDK, for any tool that pays, sends or writes.
</p>

<p align="center">
  <a href="https://pkg.go.dev/github.com/agvel-ai/mcp-idempotency"><img alt="Go reference" src="https://pkg.go.dev/badge/github.com/agvel-ai/mcp-idempotency.svg"></a>
  <a href="https://github.com/agvel-ai/mcp-idempotency/actions/workflows/test.yml"><img alt="Tests" src="https://github.com/agvel-ai/mcp-idempotency/actions/workflows/test.yml/badge.svg?branch=main"></a>
</p>

An agent calls `refund` and the answer gets lost. Try again, and it may refund twice. Give
up, and it may report a failure for a refund that went through. With this library, the
retry carries the same key and gets the first answer back.

## Why this one

**2.7 times the payments per second of the next tool we measured:**

<p>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/speed-dark.svg">
    <img width="600" src="docs/assets/speed-light.svg" alt="Payments per second, recorded in the PostgreSQL that holds the keys, with 16 callers, two servers and every commit forced to disk: mcp-idempotency 1,818, mcp-retry-safe 662, mcp-tool-idempotency 655, no library 2,004.">
  </picture>
</p>

It saves the payment and its key in one commit, where the other two need three. If the tool
calls an outside provider instead, all three are level. The disk here takes 4 ms to sync: on
faster ones the lead shrinks, and with no syncing others are faster.
[All the numbers](docs/EVALUATION.md#speed-beside-the-tools-real-code)

**The only one of the MCP tools we read that can ask your provider what happened, that
refuses an expired key, and that writes exactly once to SQLite as well as PostgreSQL:**

| | **mcp-idempotency** | [mcp-once](https://github.com/AmirK-S/mcp-once) | [mcp-retry-safe](https://github.com/ogdevhq/mcp-retry-safe) | [mcp-tool-idempotency](https://github.com/tripl3tr3s/mcp-tool-idempotency) |
|---|---|---|---|---|
| Language | **Go** | C# | TypeScript | TypeScript |
| Server dies after acting | **not run again**, unless you allow it | not run again, unless you allow it | runs again | runs again, unless you forbid it |
| Writes to your own database | **exactly once**: PostgreSQL, SQLite | exactly once: PostgreSQL | can repeat | can repeat, or end unknown |
| Outcome unknown | **can ask your provider**, or you settle it | you settle it | runs again | runs again, or you settle it |
| Retry after the key expired | **refused**, if made with `NewKey` | keys never expire | runs again | runs again |
| Stores | PostgreSQL, SQLite, files | PostgreSQL | PostgreSQL, Redis, DynamoDB | PostgreSQL |

mcp-once also needs one commit, and was not measured. In our
[models of three Go tools](docs/EVALUATION.md#against-other-tools), mcp-redoubt, mcp-resile
and finemcp, a call that timed out could run twice. Here it ends as "outcome unknown".

## We tried to break it

| what we did | what happened |
|---|---|
| Dropped requests and lost answers for 5,000 orders | **0 paid twice.** Blind retries made 1,230 extra charges |
| Killed 159 servers during 1,320 calls | **0 acted twice, 0 false answers.** 6 calls ended as "outcome unknown" |
| Simulated 1,015,500 sequences of crashes, stalls and retries | **0 acted twice, 0 false answers** |
| Broke its code on purpose, in 97 ways | **The tests noticed all 97** |
| Ran it through [somebody else's study](https://github.com/adamlahbib/mcp-retry-safety-replication) of MCP retry tools | **12 of 13 cases right**, level with the best. The miss: a client that makes a new key for each retry |

## Start

```sh
go get github.com/agvel-ai/mcp-idempotency
```

```go
// Server. postgresstore.Schema returns the statement that creates the table.
store, err := postgresstore.New(db, postgresstore.Options{})
srv.AddReceivingMiddleware(idempotency.Dedupe(store, idempotency.DedupeOptions{
	Scope: tenantOf, // the signed-in tenant or user; SingleTenant if there is only one
	Effects: map[string]idempotency.Effect{
		"transfer": idempotency.Transactional,
		"charge":   idempotency.Repeatable,
	},
}))

// Client. Retry learns from the list which tools are safe to retry.
client.AddSendingMiddleware(idempotency.Retry(idempotency.RetryOptions{}))
session, err := client.Connect(ctx, transport, nil)
_, err = session.ListTools(ctx, nil)
```

[doc_test.go](doc_test.go) has a complete example. Clients in other languages put the key in
`_meta["idempotency-key"]`. Coding agents can use the [skill](skills/mcp-idempotency/SKILL.md).

## If the server dies mid-call

Say what each tool does, and you know what a retry does:

| your tool | `Effect` | a retry |
|---|---|---|
| writes to the database that holds the keys, through `TxFromContext` | `Transactional` | runs it exactly once |
| sends `StepKey(tenant, key)` to a provider that acts once per key | `Repeatable` | runs it again, and the provider acts once |
| calls something you can ask afterwards | `OneShot` with a `Check` | asks first, then replays, runs, or says "not settled yet" |
| anything else | `OneShot`, the default | never runs it again, and says "outcome unknown" |

A tool wrongly marked `Repeatable` can act twice.

## Before you rely on it

- **It is experimental.** Power cuts and PostgreSQL failover were not tested.
- **A call without a key is not protected.** `RequireKey` refuses it.
- **A new key is a new payment.** `Retry` keeps one key for its own retries. After a
  restart, send the same one with `WithKey` and `StepKey`.
- **`Scope` is the tenant or user,** never the session, which changes on a reconnect.
- **Every copy of a server uses the same store:** `postgresstore` for several machines,
  `sqlitestore` for one, `filestore` for one process without a database, not on Windows. If
  the store is lost, so are the keys.
- **Keys last 24 hours by default.** After that, a key from `NewKey` is refused, and one you
  made up yourself runs again.
- **You may not need this** if your backend already refuses a duplicate order number.

## More

[Reference](docs/REFERENCE.md) · [Evaluation](docs/EVALUATION.md) ·
[Changelog](CHANGELOG.md) · [Contributing](.github/CONTRIBUTING.md) ·
[Security](.github/SECURITY.md)

Tested on Go 1.26 and 1.27, PostgreSQL 14 and 18, and go-sdk v1.9.1.

Created by [Ashwin Gopalsamy](https://github.com/ashwingopalsamy) at
[Agvel](https://agvel.org). Licensed under [Apache 2.0](LICENSE): whoever passes this code
on, changed or not, has to keep the credit in [NOTICE](NOTICE).
