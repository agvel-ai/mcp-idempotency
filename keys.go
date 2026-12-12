package idempotency

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/ashwingopalsamy/mcp-idempotency/internal/jcs"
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
)

// MaxKeyLen bounds the length of a key the server accepts.
const MaxKeyLen = 255

type ctxKey int

const (
	keyCtx ctxKey = iota
	scopeCtx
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

// WithScope returns a context whose tools/call keys are derived from scope,
// the tool name and the canonical arguments, when [RetryOptions.DeriveKeys]
// is set. A scope is usually a run or conversation id: within it, the same
// intent always yields the same key, so a model that repeats a call after a
// restart cannot act twice.
func WithScope(ctx context.Context, scope string) context.Context {
	return context.WithValue(ctx, scopeCtx, scope)
}

// DeriveKey returns the key for a call to tool with args in scope. args is
// canonicalized with RFC 8785 first, so map order and number spelling
// (100, 100.0, 1e2) do not change the key.
func DeriveKey(scope, tool string, args any) (string, error) {
	canon, err := canonicalArgs(args)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	writeField(h, scope)
	writeField(h, tool)
	h.Write(canon)
	return "mcpk_" + hex.EncodeToString(h.Sum(nil))[:32], nil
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

type writer interface{ Write([]byte) (int, error) }

// writeField writes s with a length prefix, so ("ab","c") and ("a","bc")
// hash differently.
func writeField(w writer, s string) {
	var n [8]byte
	l := uint64(len(s))
	for i := range n {
		n[i] = byte(l >> (8 * i))
	}
	w.Write(n[:])
	w.Write([]byte(s))
}

func randomKey() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("idempotency: crypto/rand: " + err.Error())
	}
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
