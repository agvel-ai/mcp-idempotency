<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/header-dark.webp">
  <img src="docs/assets/header-light.webp" alt="mcp-idempotency: payment retries for AI agents, over MCP. A card reader answers an agent's retried charge with Already paid, charged once.">
</picture>

<p align="center">
  <b>Retry MCP tool calls without doing the work twice.</b><br>
  Client retry and server deduplication, as middleware for the official Go SDK.
</p>

<p align="center">
  <img alt="Go 1.26" src="https://img.shields.io/badge/go-1.26-00ADD8">
  <img alt="go-sdk v1.9.1" src="https://img.shields.io/badge/modelcontextprotocol%2Fgo--sdk-v1.9.1-0f172a">
  <img alt="status: experimental" src="https://img.shields.io/badge/status-experimental-f59e0b">
</p>

For any MCP tool that pays, sends or writes. An agent calls `refund`, and the response is
lost. If it retries, it may refund twice. If it gives up, it may report a failure for a
refund that happened. With this library the agent sends a key with each write. The server
keeps the result under that key, and answers every retry with it. When nobody can know
whether a call acted, the caller is told so, and gets the key to find out.

```sh
go get github.com/ashwingopalsamy/mcp-idempotency
```

```go
// server
store, err := postgresstore.New(db, postgresstore.Options{}) // or sqlitestore, filestore, memory
srv.AddReceivingMiddleware(idempotency.Dedupe(store, idempotency.DedupeOptions{
	Scope: tenantOf, // whose key it is; idempotency.SingleTenant if there is one user
	Effects: map[string]idempotency.Effect{
		"transfer": idempotency.Transactional,
		"charge":   idempotency.Repeatable,
	},
}))

// client
client.AddSendingMiddleware(idempotency.Retry(idempotency.RetryOptions{}))
```

[example_test.go](example_test.go) is a complete program.

## If the server dies in the middle of a call

You say what each tool does, and that decides what can be promised:

| your tool | `Effect` | what happens |
|---|---|---|
| writes to the database that holds the keys | `Transactional` | exactly once: the write commits together with its key |
| passes the key to a provider that acts once per key | `Repeatable` | a retry runs it again, and the provider acts once |
| calls something that can be asked afterwards | `OneShot` with a `Check` | a retry asks first, then replays or runs |
| anything else | `OneShot`, the default | never run again; the caller is told that the outcome is unknown |

A key made by the library also says when it was made, so a retry that comes after its
record is gone (24 hours by default) is refused, not run again.

## Stores

| store | for | `Transactional` |
|---|---|---|
| `postgresstore` | servers on several machines | yes |
| `sqlitestore` | servers on one machine, no cgo | yes |
| `filestore` | one process, no database, not on Windows | no |
| `NewMemoryStore` | tests: it forgets every key when it stops | no |

Your own store works too, if it passes [`storetest`](storetest).

## Measured

- **Lost responses:** 5,000 orders with dropped requests and lost responses. Blind retry
  charged 1,230 duplicates; this library none, and every order succeeded.
- **Killed servers:** 159 kills during 1,320 calls over HTTP. No second effect and no
  false answer; 6 calls, all to a plain `OneShot` tool, ended as outcome unknown.
- **Order of steps:** 1,015,500 orders of two or three attempts, with crashes and stalls.
  No second effect and no false answer.
- **Somebody else's study:** 10 of 11 single-server cases right, and both two-server cases.
  That ties with the best of the other five tools. The miss: a client that makes a new key
  for each retry.
- **Speed:** payments per second with 16 callers, two servers and one PostgreSQL that
  forces every commit to disk:

| | payments/s |
|---|---:|
| no protection | 2,004 |
| **mcp-idempotency, `Transactional`** | **1,818** |
| mcp-retry-safe | 662 |
| mcp-tool-idempotency | 655 |

The lead comes from committing the payment and its key together, and shrinks on faster
disks. Method, raw results, and where other tools are faster:
[docs/EVALUATION.md](docs/EVALUATION.md).

## Limits

- The agent has to send the same key again. `StepKey` gives a restarted agent the same
  key for the same step.
- If the store is lost, so are the keys. That includes a PostgreSQL failover that loses
  the last commits.
- If your backend already refuses duplicates by a natural key, such as an order number,
  blind retries are as safe, and you do not need this.
- There is no Redis or DynamoDB store.
  [mcp-retry-safe](https://github.com/ogdevhq/mcp-retry-safe) (TypeScript) has both. For C#
  there is [mcp-once](https://github.com/AmirK-S/mcp-once), which also commits a write
  together with its key.

## More

- [Reference](docs/REFERENCE.md): handlers, when the client retries, what the server
  answers, the wire contract for other languages
- [Evaluation](docs/EVALUATION.md): measurements, comparisons, adversarial reviews
- [Skill for coding agents](skills/mcp-idempotency/SKILL.md)
- [Contributing](CONTRIBUTING.md), [security](SECURITY.md), [changelog](CHANGELOG.md)

Experimental. Tested on Go 1.26 and 1.27, PostgreSQL 14 and 18, and go-sdk v1.9.1.
No licence has been chosen yet.
