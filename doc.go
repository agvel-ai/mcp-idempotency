// Package idempotency makes MCP tool calls safe to retry.
//
// An agent that calls a tool which moves money, sends mail or writes a row
// cannot simply retry when the call fails: if the request reached the server
// and only the response was lost, a retry does the work twice. This package
// solves this with two middlewares for the official Go SDK
// (github.com/modelcontextprotocol/go-sdk):
//
//   - [Retry] is client sending middleware. It retries tools/call with capped,
//     jittered backoff, attaches an idempotency key to every call that is not
//     read-only, and refuses to retry a call whose outcome is unknown unless a
//     retry is provably safe: the tool is read-only or idempotent by its
//     annotations, or the server marks the tool as deduplicated in tools/list. When it cannot retry it
//     returns an [*OutcomeUnknownError] that carries the key, so the caller can
//     reconcile later with the same key instead of guessing.
//
//   - [Dedupe] is server receiving middleware. A tools/call that carries a key
//     runs at most once per key while its record lives: concurrent duplicates
//     wait for the first and get its result, later duplicates get the stored
//     result, and a key reused with different arguments is rejected. Records
//     are held under a renewable lease. When a holder vanishes, the next call
//     with its key is told the outcome is unknown, unless the server opts in
//     to running it again with [TakeoverRerun].
//
// The key travels in the request's _meta under [MetaKey]. Tool handlers can
// read it with [KeyFromContext] and pass it to a downstream API that has its
// own idempotency keys, which closes the last gap: a server that crashes after
// the side effect but before saving the result. [CallInfo.Fence] serves the
// same purpose for a backend that can refuse stale writers.
package idempotency
