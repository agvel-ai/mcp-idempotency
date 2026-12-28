package idempotency

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency/internal/jcs"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// MetaKey is the _meta property that carries an idempotency key on a
// tools/call request. The server echoes it on the result.
const MetaKey = "idempotency-key"

// MetaStatus is the _meta property the server sets on a keyed result:
// [StatusExecuted] the first time, [StatusReplayed] for a stored result, or one
// of the others.
const MetaStatus = "idempotency-status"

// Values of [MetaStatus].
const (
	StatusExecuted = "executed"
	// StatusReplayed: the stored result of an earlier call, or what
	// [DedupeOptions.Check] or [ResolveOutcome] found out about it.
	StatusReplayed = "replayed"
	// StatusReleased: the call's result is not kept (see
	// [DedupeOptions.Cache]), mostly because the tool says it did nothing. A
	// retry with the key runs the call again.
	StatusReleased = "released"
	// StatusUnrecorded: the call ran, but the store could not be told how
	// it ended. A retry after the lease lapses gets [CodeOutcomeUnknown],
	// or runs the call again if the tool is [Repeatable].
	StatusUnrecorded = "unrecorded"
)

// MaxKeyLen bounds the length of a key the server accepts.
const MaxKeyLen = 255

type ctxKey int

const (
	keyCtx ctxKey = iota
	infoCtx
	txCtx
)

// WithKey returns a context whose tools/call requests all carry key. Use a
// fresh context per logical call: two different calls made with the same
// context share the key, and the server answers the second with the first
// one's result, or rejects it if its arguments differ.
//
// Use it to resume after an [*OutcomeUnknownError]: call the tool again with
// the key from the error and the same arguments, and a deduplicating server
// returns the first result.
func WithKey(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, keyCtx, key)
}

// StepKey returns a stable key for one step of a run: the same run and step
// always give the same key, so an agent that restarts and replays its plan
// cannot act twice, while two steps that happen to send identical arguments
// (two separate $5 refunds) keep separate keys. Name steps by intent, such
// as "refund-1" and "refund-2", not by their arguments.
//
// If run was made with [NewKey], the step's key says when the run started, so
// a server refuses it once it may have forgotten the step, instead of running
// the step again. See [KeyTime].
func StepKey(run, step string) string {
	sum := sha256.Sum256(appendField(appendField(nil, run), step))
	id := [16]byte(sum[:])
	if made, ok := KeyTime(run); ok {
		return timedKey(made, id)
	}
	return keyPrefix + hex.EncodeToString(id[:])
}

const (
	keyPrefix  = "mcpk_"
	timeDigits = 12 // of hexadecimal, enough for 8,000 years of milliseconds
)

// NewKey returns a new random key that says when it was made. [Retry] makes
// one for every call without a key. Make your own to keep it across a restart
// of the agent, or to start a run for [StepKey].
func NewKey() string {
	var id [16]byte
	rand.Read(id[:]) // never fails
	return timedKey(time.Now(), id)
}

func timedKey(made time.Time, id [16]byte) string {
	var ms [8]byte
	binary.BigEndian.PutUint64(ms[:], uint64(made.UnixMilli()))
	var b [len(keyPrefix) + timeDigits + 1 + 2*len(id)]byte
	n := copy(b[:], keyPrefix)
	n += hex.Encode(b[n:], ms[len(ms)-timeDigits/2:])
	b[n] = '_'
	hex.Encode(b[n+1:], id[:])
	return string(b[:])
}

// KeyTime returns when a key from [NewKey] was made, by its maker's clock, or
// the run of a [StepKey] was. ok is false for any other key.
func KeyTime(key string) (made time.Time, ok bool) {
	rest, ok := strings.CutPrefix(key, keyPrefix)
	if !ok || len(rest) != timeDigits+1+32 || rest[timeDigits] != '_' {
		return time.Time{}, false
	}
	ms, err := strconv.ParseUint(rest[:timeDigits], 16, 63)
	if err != nil {
		return time.Time{}, false
	}
	return time.UnixMilli(int64(ms)), true
}

// Fingerprint identifies a call's intent: the tool name and its canonical
// arguments. The server stores it with a key and rejects a later call that
// reuses the key with another fingerprint.
func Fingerprint(tool string, args any) (string, error) {
	raw, err := rawArgs(args)
	if err != nil {
		return "", err
	}
	return sumCall(tool, raw)
}

// sumCall hashes a string and the canonical form of some arguments.
func sumCall(s string, args []byte) (string, error) {
	b := make([]byte, 0, 8+len(s)+len(args)) // the canonical form is hardly ever longer
	b, err := jcs.Append(appendField(b, s), args)
	if err != nil {
		return "", err
	}
	return hexSum(b), nil
}

// hexSum returns the SHA-256 of b in hexadecimal.
func hexSum(b []byte) string {
	sum := sha256.Sum256(b)
	var out [2 * sha256.Size]byte
	hex.Encode(out[:], sum[:])
	return string(out[:])
}

// callFingerprint extends Fingerprint with the continuation state of an
// input-required call, as "fingerprint/continuation", so a key cannot replay
// the answer given to other input. A retry of the whole flow, which sends no
// state, still matches; see fingerprintMatches.
func callFingerprint(p *mcp.CallToolParamsRaw) (string, error) {
	fp, err := Fingerprint(p.Name, p.Arguments)
	if err != nil || (p.RequestState == "" && len(p.InputResponses) == 0) {
		return fp, err
	}
	raw, err := rawArgs(p.InputResponses)
	if err != nil {
		return "", err
	}
	state, err := sumCall(p.RequestState, raw)
	return fp + "/" + state, err
}

// fingerprintMatches reports whether an incoming call may use a key stored
// with fingerprint stored: the same call, or the start of an input-required
// flow whose continuation was stored.
func fingerprintMatches(stored, incoming string) bool {
	return stored == incoming || (!strings.Contains(incoming, "/") && strings.HasPrefix(stored, incoming+"/"))
}

// rawArgs returns a call's arguments as JSON. None at all count as {}.
func rawArgs(args any) (raw []byte, err error) {
	switch a := args.(type) {
	case nil:
	case json.RawMessage:
		raw = a
	default:
		if raw, err = json.Marshal(a); err != nil {
			return nil, fmt.Errorf("idempotency: marshal arguments: %w", err)
		}
	}
	if len(raw) == 0 || string(raw) == "null" {
		return []byte("{}"), nil
	}
	return raw, nil
}

// appendField appends s with a length prefix, so ("ab","c") and ("a","bc") hash
// differently.
func appendField(b []byte, s string) []byte {
	return append(binary.LittleEndian.AppendUint64(b, uint64(len(s))), s...)
}

// CallInfo describes a keyed call to a tool handler behind [Dedupe].
type CallInfo struct {
	// Key is the idempotency key of the call.
	Key string
	// TakenOver is true when an earlier attempt with this key held the key
	// and its lease ran out without a result: that attempt may have done
	// some or all of its work. A handler should check downstream state, or
	// pass Key to a downstream API, before acting again.
	TakenOver bool
	// Fence grows with every acquisition of any key in the store. Send it
	// with a write to a resource that keeps the highest fence it has seen
	// per key and refuses lower ones: that stops a holder that stalled
	// past its lease from writing after its successor did. It counts only
	// within one store: a [MemoryStore] starts again at 1 in a new process.
	Fence uint64
}

// KeyFromContext returns the idempotency key of the call a tool handler is
// serving, or "" if the call carried none or [Dedupe] is not installed.
func KeyFromContext(ctx context.Context) string {
	info, _ := InfoFromContext(ctx)
	return info.Key
}

// InfoFromContext returns details of the keyed call a tool handler is
// serving. ok is false if the call carried no key.
func InfoFromContext(ctx context.Context) (info CallInfo, ok bool) {
	info, ok = ctx.Value(infoCtx).(CallInfo)
	return info, ok
}
