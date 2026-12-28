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
//     annotations, or the server marks the tool as deduplicated in tools/list.
//     When it cannot retry, it returns an [*OutcomeUnknownError] that carries
//     the key, so the caller can reconcile later instead of guessing.
//
//   - [Dedupe] is server receiving middleware. A tools/call that carries a key
//     has at most one run at a time, and none once a result is stored:
//     concurrent duplicates wait for the first and get its result, later
//     duplicates get the stored result, and a key reused with different
//     arguments is rejected.
//
// What can be promised when a server dies in the middle of a call depends on
// what the tool does, so [DedupeOptions].Effects says it for each tool:
//
//   - A [Transactional] tool writes through [TxFromContext] to the store's own
//     database. Its writes and the record of the call commit together, so they
//     happen exactly once. It needs a [TxStore]: packages postgresstore and
//     sqlitestore have one.
//   - A [Repeatable] tool passes [KeyFromContext] or [CallInfo].Fence to a
//     backend that acts once for it, and is run again.
//   - A [OneShot] tool, the default, is never run again. The next call with the
//     key is told that the outcome is unknown, unless [DedupeOptions].Check can
//     find it out. [StatusTool] and [ResolveOutcome] help with the rest.
//
// The key travels in the request's _meta under [MetaKey]. Make keys with
// [NewKey], or with [StepKey] from a run made with it: such a key says when it
// was made, so a retry that comes after the record is gone is refused instead of
// run again.
package idempotency
