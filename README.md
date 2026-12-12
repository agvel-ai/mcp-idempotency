# mcp-idempotency

Retries and idempotency keys for MCP tool calls, as middleware for the official
[MCP Go SDK](https://github.com/modelcontextprotocol/go-sdk).

An agent that calls `charge`, `refund` or `create_ticket` over a network will
sooner or later send a call and get no answer. Maybe the request never arrived.
Maybe the server ran it and the response was lost. The client cannot tell which.
Retrying a read is harmless; retrying a write can charge a customer twice, and
giving up can leave an agent believing a payment failed when it went through.

mcpretry is two small pieces that solve this together:

- **`Retry`**, client middleware. Retries reads freely, attaches an
  idempotency key to every write, and resends a write whose outcome is unknown
  only when that is safe. When it is not safe, the caller gets an
  `OutcomeUnknownError` carrying the key, never a plain failure.
- **`Dedupe`**, server middleware. Runs each key once, makes concurrent
  duplicates wait for the first call, replays the stored result to retries,
  and rejects a key reused with different arguments.

Either half works alone. Together they give exactly-once effects under
request and response loss.

```
go get github.com/ashwingopalsamy/mcp-idempotency
```

## Results

`go run ./cmd/faultbench` charges 1,000 orders five times (seeds 1 to 5) through
an in-memory MCP connection that drops 10% of requests before the server and
loses 20% of responses after the server ran the call:

| strategy | succeeded | outcome unknown | other errors | orders charged | duplicate charges | sends per order |
|---|---:|---:|---:|---:|---:|---:|
| no retry | 72.1% | 0.0% | 27.9% | 89.8% | 0 | 1.00 |
| blind retry | 100.0% | 0.0% | 0.0% | 100.0% | 1230 | 1.38 |
| mcpretry, server without Dedupe | 72.1% | 27.9% | 0.0% | 89.8% | 0 | 1.00 |
| mcpretry + Dedupe | 100.0% | 0.0% | 0.0% | 100.0% | 0 | 1.38 |

Read the rows this way:

- **No retry** reports 27.9% of calls as failed, but 17.7% of all orders were
  in fact charged. The agent is told "failed" about payments that went through.
- **Blind retry** (resend every failure) gets every call through and charges
  1,230 orders twice.
- **mcpretry against a server without `Dedupe`** refuses to resend a write it
  cannot prove is safe. Nothing is charged twice, and every call it could not
  finish is reported as *outcome unknown* with its key, so the agent knows to
  reconcile rather than to retry or to give up.
- **mcpretry with `Dedupe`** gets every call through with no duplicates, at the
  same cost in sends as blind retry.

The same property is a test: `TestExactlyOnceUnderFaults` charges 400 orders
with 16 concurrent callers under the same kind of loss and fails on any
duplicate or any failed call.

## Usage

Server:

```go
caps := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
idempotency.Advertise(caps) // tells clients that keys are honoured
srv := mcp.NewServer(impl, &mcp.ServerOptions{Capabilities: caps})

mcp.AddTool(srv, &mcp.Tool{
	Name:        "refund",
	Annotations: &mcp.ToolAnnotations{DestructiveHint: ptr(true)},
}, refund)

srv.AddReceivingMiddleware(idempotency.Dedupe(store, idempotency.DedupeOptions{
	Scope: tenantFromRequest, // keys are namespaced per caller
}))
```

Client:

```go
client := mcp.NewClient(impl, nil)
client.AddSendingMiddleware(idempotency.Retry(idempotency.RetryOptions{
	MaxAttempts: 5,
	MaxElapsed:  30 * time.Second,
}))
cs, _ := client.Connect(ctx, transport, nil)
cs.ListTools(ctx, nil) // Retry learns each tool's annotations from this

ctx = idempotency.WithKey(ctx, "refund-"+chargeID) // optional: your own key
res, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "refund", Arguments: args})

var unknown *idempotency.OutcomeUnknownError
if errors.As(err, &unknown) {
	// The refund may or may not have happened. Look it up, or call again
	// later with unknown.Key. Never call again with a new key.
}
```

Inside a tool handler, `idempotency.KeyFromContext(ctx)` returns the key, to pass
on to a payment provider or database that takes one of its own.

`example_test.go` is a complete program.

## When a call is retried

Retry decides per tool, from the tool's MCP annotations or from
`RetryOptions.Tools`, which overrides them. A tool the client has not seen in
`tools/list` is treated as a non-idempotent write.

| what happened | read-only tool | idempotent tool | other write, server dedupes | other write, server does not |
|---|---|---|---|---|
| no response (dropped, lost, timed out, HTTP 5xx or reset) | retry | retry, same key | retry, same key | stop: outcome unknown |
| error result with `_meta.retryable: true` | retry | retry | retry | retry |
| key still in progress (`-32061`) | n/a | wait and retry | wait and retry | wait and retry |
| other JSON-RPC error | return it | return it | return it | return it |
| connection closed | return it | return it | stop: outcome unknown | stop: outcome unknown |
| server says an earlier call with the key was interrupted (`-32063`) | n/a | stop: outcome unknown | stop: outcome unknown | stop: outcome unknown |

A tool counts as deduplicated if the server advertises the capability
(`Advertise`, which can name the tools it covers), if that tool has already
echoed a key status on a result, or if you set
`Dedupe: idempotency.DedupeAssumed`. The SDK reports HTTP failures such as a 502
from a gateway as JSON-RPC error `-32005` from its own transport; Retry treats
that, like a dropped connection, as no answer, because the server may have run
the call. Waits use capped exponential backoff with
full jitter, and honour the server's `retryAfterMs` hint.

Keys are random per call by default. With `DeriveKeys: true` and a scope set
by `WithScope(ctx, runID)`, the key is a hash of the scope, the tool name and
the arguments in RFC 8785 canonical form, so a restarted agent run produces the
same keys for the same calls. A key the caller sets with `WithKey`, or in
`_meta` directly, always wins.

## What Dedupe does

For a `tools/call` that carries a key:

1. **First call:** takes the key under a lease, runs the handler, renews the
   lease while it runs, then stores the result for `TTL` (24 hours by default).
2. **Concurrent duplicate:** waits for the first call (up to `InFlightWait`,
   5 seconds by default) and returns its result; after that, returns
   `-32061` with a `retryAfterMs` hint.
3. **Later retry:** returns the stored result without running the handler.
4. **Same key, different arguments:** returns `-32062`. Arguments are compared
   by a SHA-256 of their canonical JSON, so field order and number spelling
   (`1250` and `1.25e3`) do not matter.
5. **Holder died:** once its lease lapses, the next call takes the key over and
   runs; the handler sees `CallInfo.TakenOver` and can check for a partial
   effect.

What happens to the key depends on how the call ended:

| the call ended with | key |
|---|---|
| a result, error results included | stored and replayed for `TTL` |
| an error result with `_meta.retryable: true` | released: the tool says it did nothing, so a retry runs it |
| a JSON-RPC error (rejected before it ran, such as invalid params) | released |
| a cancellation, a panic or a plain Go error from a raw handler | marked *outcome unknown* for `TTL`: retries get `-32063` |
| a result asking for more input (the stateless spec's `input_required`) | released, for the follow-up call that completes it |

The third row matters more than it looks. When a client gives up on an attempt
it cancels the request, and a handler that stops on that cancellation may
already have written to a database or called a payment provider. Neither side
knows, so the server refuses to run that key again and the client reports the
outcome as unknown instead of charging twice. Calls without a key pass
through untouched.

`Store` is a four-method interface (`Acquire`, `Extend`, `Complete`,
`Release`). `MemoryStore` is included for a single process; a Redis or SQL
store fits the same interface, and `MemoryStore` documents the semantics it
must keep.

## Wire format

| | |
|---|---|
| key | `params._meta["idempotency-key"]`, a string of at most 255 bytes |
| status on results | `result._meta["idempotency-status"]`: `"executed"` or `"replayed"` |
| capability | `capabilities.experimental.idempotency = {"metaKey": "idempotency-key"}` |
| in progress | JSON-RPC error `-32061`, `data: {"retryAfterMs": n}` |
| key reused with other arguments | JSON-RPC error `-32062` |
| earlier call with the key interrupted | JSON-RPC error `-32063` |
| capability limited to some tools | `{"metaKey": "idempotency-key", "tools": ["refund", "charge"]}` |

The MCP spec does not define idempotency keys. A proposal to add one
(SEP-3182, `params.idempotencyKey` on `tools/call`) was closed without being
merged in August 2026, so this uses `_meta`, which every SDK already carries,
and an experimental capability. The three error codes are provisional and would
change to match a spec that defines them.

## How this differs from what exists

As of December 2026:

- **[mcp-retry-safe](https://github.com/ogdevhq/mcp-retry-safe)** (TypeScript)
  has the same client-and-server shape, `_meta` key and leases. mcpretry is
  the Go equivalent on the official SDK, and adds coalescing of concurrent
  duplicates, takeover reporting to the handler, a key-derivation mode for
  restarted runs, and a reproducible fault benchmark.
- **[mcp-tool-idempotency](https://github.com/tripl3tr3s/mcp-tool-idempotency)**
  (TypeScript) is server-side only.
- **[mcp-redoubt](https://github.com/oscarbol09/mcp-redoubt)** (Go) is a proxy
  binary that caches results keyed on session, tool and canonical arguments. It
  does not retry, does not cover calls still in flight, and its packages are
  internal, so it cannot be imported.
- **[mcp-resile](https://github.com/cinar/mcp-resile)** (Go) is a gateway
  binary on the official SDK that retries on transport errors, 5xx and 429
  with full jitter. It does not read tool annotations and leaves idempotency
  out of scope, so it will resend a write whose response was lost.

mcpretry is a library rather than a process in the path: two middlewares you
add to the client and server you already have, which decide per tool from the
annotations the server already publishes.

## Limits

- **The handler and the store are not one transaction.** If the process dies
  after the side effect and before the result is stored, the lease lapses and
  the next retry runs the handler again. Pass `KeyFromContext(ctx)` to the
  downstream system that performs the effect (most payment APIs accept one), or
  check `CallInfo.TakenOver` and look before acting.
- **Annotations are hints.** A server can mark a write as read-only. Use
  `RetryOptions.Tools` to override what you do not trust.
- **Keys must be stable with arguments.** A retry with changed arguments, even
  a free-text field, is a conflict. That is deliberate: the server cannot know
  which fields matter.
- **Canonical JSON departs from RFC 8785 in one place.** RFC 8785 compares
  numbers as doubles, so the ids `9007199254740993` and `9007199254740992`
  would hash the same. mcpretry writes integers at or above 2^53 exactly
  instead. Equal arguments still hash equal; only distinct large ids stay
  distinct. Lone UTF-16 surrogates and duplicate object keys are not rejected.
- **`MemoryStore` is one process.** Several replicas need a shared store.
- **Not yet tried against a remote transport under real network faults.** The
  tests and the benchmark inject faults in-process.

## Tests

```
go test -race ./...
go test -run xxx -bench . .
go run ./cmd/faultbench
```

The suite covers the retry table above case by case, concurrent duplicates
(20 callers, one execution), key conflicts, leases that lapse and are taken
over, leases renewed under a slow handler, TTL expiry, tenant scopes, panics,
an unreachable store, cancelled and panicking handlers, HTTP-level transport
failures, capabilities limited to some tools, multi-round-trip tool calls, RFC 8785 number formatting,
a fuzz test for canonical JSON, and the end-to-end fault runs.

Overhead on an in-memory connection (shared 4 vCPU VM, Go 1.25, so timings
vary by about a third between runs): a write through `Retry` and `Dedupe`
costs about 30 µs and 85 allocations more than a plain write, against a round
trip of roughly 100 to 130 µs. A replayed call is cheaper than a first one.
Fingerprinting arguments costs about 4 µs for a small call and 0.13 ms for
16 KB. Over a real network the overhead is noise next to the round trip.

## License

Not chosen yet.
