package idempotency

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"io"
	"strings"

	"github.com/ashwingopalsamy/mcp-idempotency/internal/jcs"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// MetaKey is the _meta property that carries an idempotency key on a
// tools/call request. The server echoes it on the result.
const MetaKey = "idempotency-key"

// MetaStatus is the _meta property the server sets on a keyed result:
// [StatusExecuted] the first time, [StatusReplayed] for a stored result.
const MetaStatus = "idempotency-status"

// Values of [MetaStatus].
const (
	StatusExecuted = "executed"
	StatusReplayed = "replayed"
	// StatusUnrecorded: the call ran, but the store could not be told how
	// it ended. A retry after the lease lapses gets [CodeOutcomeUnknown],
	// or runs the call again under [TakeoverRerun].
	StatusUnrecorded = "unrecorded"
)

// MaxKeyLen bounds the length of a key the server accepts.
const MaxKeyLen = 255

type ctxKey int

const (
	keyCtx ctxKey = iota
	infoCtx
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
func StepKey(run, step string) string {
	h := sha256.New()
	writeField(h, run)
	writeField(h, step)
	return "mcpk_" + hex.EncodeToString(h.Sum(nil))[:32]
}

// Fingerprint identifies a call's intent: the tool name and its canonical
// arguments. The server stores it with a key and rejects a later call that
// reuses the key with another fingerprint.
func Fingerprint(tool string, args any) (string, error) {
	canon, err := canonicalArgs(args)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	writeField(h, tool)
	h.Write(canon)
	return hex.EncodeToString(h.Sum(nil)), nil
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
	ir, err := canonicalArgs(p.InputResponses)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	writeField(h, p.RequestState)
	h.Write(ir)
	return fp + "/" + hex.EncodeToString(h.Sum(nil)), nil
}

// fingerprintMatches reports whether an incoming call may use a key stored
// with fingerprint stored: the same call, or the start of an input-required
// flow whose continuation was stored.
func fingerprintMatches(stored, incoming string) bool {
	return stored == incoming || (!strings.Contains(incoming, "/") && strings.HasPrefix(stored, incoming+"/"))
}

func canonicalArgs(args any) ([]byte, error) {
	var raw []byte
	switch a := args.(type) {
	case nil:
		raw = []byte("{}")
	case json.RawMessage:
		raw = a
		if len(raw) == 0 {
			raw = []byte("{}")
		}
	default:
		b, err := json.Marshal(a)
		if err != nil {
			return nil, fmt.Errorf("idempotency: marshal arguments: %w", err)
		}
		raw = b
	}
	if string(raw) == "null" {
		raw = []byte("{}")
	}
	return jcs.Transform(raw)
}

// writeField writes s with a length prefix, so ("ab","c") and ("a","bc")
// hash differently.
func writeField(h hash.Hash, s string) {
	h.Write(binary.LittleEndian.AppendUint64(nil, uint64(len(s))))
	io.WriteString(h, s)
}

func randomKey() string {
	var b [16]byte
	rand.Read(b[:]) // never fails
	return "mcpk_" + hex.EncodeToString(b[:])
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
