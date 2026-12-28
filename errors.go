package idempotency

import (
	"errors"
	"fmt"
	"time"
)

// JSON-RPC error codes the server middleware returns. They sit in the
// implementation-defined server range (-32000 to -32099) of JSON-RPC 2.0.
const (
	// CodeNotStarted means this call did nothing: the idempotency store was
	// unavailable or full, so the call was not run, or it was
	// [Transactional] and was rolled back. It may be retried with the same
	// key. The error data holds {"retryAfterMs": n}.
	CodeNotStarted = -32060
	// CodeInProgress means the call with this key is not settled yet: it is
	// still running, or it was interrupted and the next retry checks on it
	// or runs it again.
	// The error data holds {"retryAfterMs": n}. Retrying with the same key
	// is always safe, and is how to learn the outcome.
	CodeInProgress = -32061
	// CodeKeyConflict means the key was used before with a different tool
	// or different arguments. It is a client bug and is never retried.
	CodeKeyConflict = -32062
	// CodeOutcomeUnknown means an earlier call with this key was
	// interrupted on the server (cancelled, panicked or failed after it may
	// have acted), so the server itself does not know whether it took
	// effect. It is never retried: reconcile before calling again with a
	// new key.
	CodeOutcomeUnknown = -32063
	// CodeResultNotKept means an earlier call with this key ran to the end,
	// but its result was not kept for replay, mostly because it was too large. It is never retried:
	// the call took effect, and running it again would act twice.
	CodeResultNotKept = -32065
	// CodeKeyExpired means the key is older than the server remembers, and
	// there is no record of it. This call was not run. An earlier one with
	// the key may have been, so it is never retried.
	CodeKeyExpired = -32064
)

// ErrOutcomeUnknown matches every [*OutcomeUnknownError] with errors.Is.
var ErrOutcomeUnknown = errors.New("idempotency: tool call outcome unknown")

// OutcomeUnknownError reports a tools/call that may or may not have taken
// effect: the request may have reached the server, and no result came back.
// The client did not retry, or ran out of attempts, because a retry was not
// provably safe. Keep Key: calling the tool again with [WithKey] and the same
// arguments returns the first result if the server deduplicates keys.
type OutcomeUnknownError struct {
	Tool     string
	Key      string // "" if the call carried no key
	Attempts int
	Elapsed  time.Duration
	// Reason says why the client stopped: "not retryable", "attempts
	// exhausted", "deadline", "connection closed", "interrupted on the
	// server", "key expired" or "earlier attempt unresolved": the last
	// answer is an error that does not say what became of an attempt before
	// it.
	Reason string
	Err    error // the last error
}

func (e *OutcomeUnknownError) Error() string {
	k := e.Key
	if k == "" {
		k = "none"
	}
	return fmt.Sprintf("idempotency: outcome of %s unknown after %d attempt(s) (%s, key %s): %v",
		e.Tool, e.Attempts, e.Reason, k, e.Err)
}

func (e *OutcomeUnknownError) Unwrap() []error { return []error{ErrOutcomeUnknown, e.Err} }
