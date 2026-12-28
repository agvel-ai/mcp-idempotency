package idempotency

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency/internal/jcs"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// StatusToolName is the name of the tool [StatusTool] returns.
const StatusToolName = "idempotency_status"

// CallStatus is what [StatusTool] answers about a key.
type CallStatus struct {
	// Status is "completed", "result_not_kept" (the call ran, but there is
	// no copy of its result), "in_progress", "unknown" (the call was
	// interrupted and may have acted) or "not_found". Not found means that
	// no call with the key is on record: none arrived yet, it was refused or
	// left nothing behind, or it is older than the server remembers.
	Status string `json:"status"`
	// Result is the call's result, if completed.
	Result json.RawMessage `json:"result,omitempty"`
	// Digest is the SHA-256, in hexadecimal, of Result in the canonical form
	// of RFC 8785. It stays the same for as long as the result is kept.
	Digest string `json:"digest,omitempty"`
}

// StatusTool returns a read-only tool that tells a caller what became of a call
// from its key alone, without the arguments and without running anything. It
// serves an agent that lost its state but kept the key. Install it with
//
//	server.AddTool(idempotency.StatusTool(store, scope))
//
// scope must be the [DedupeOptions.Scope] of the server, so that callers see
// only their own calls.
func StatusTool(store Store, scope func(ctx context.Context, req *mcp.CallToolRequest) string) (*mcp.Tool, mcp.ToolHandler) {
	if store == nil || scope == nil {
		panic("idempotency: StatusTool needs a Store and a scope")
	}
	tool := &mcp.Tool{
		Name:        StatusToolName,
		Description: "Look up what became of an earlier tool call by its idempotency key. Runs nothing.",
		Annotations: &mcp.ToolAnnotations{ReadOnlyHint: true},
		InputSchema: json.RawMessage(`{"type":"object","properties":{"key":{"type":"string","minLength":1,"maxLength":255,` +
			`"description":"The idempotency key the call was sent with."}},"required":["key"],"additionalProperties":false}`),
	}
	return tool, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
		var in struct {
			Key string `json:"key"`
		}
		if err := json.Unmarshal(req.Params.Arguments, &in); err != nil || in.Key == "" || len(in.Key) > MaxKeyLen {
			return nil, invalidParams("key must be a string of 1 to %d bytes", MaxKeyLen)
		}
		s := scope(ctx, req)
		if s == "" {
			return nil, &jsonrpc.Error{Code: jsonrpc.CodeInvalidRequest, Message: "idempotency: no scope for this caller"}
		}
		rec, err := store.Lookup(ctx, storeKey(s, in.Key))
		if err != nil {
			return nil, fmt.Errorf("idempotency store unavailable: %w", err)
		}
		st, err := statusOf(rec)
		if err != nil {
			return nil, err
		}
		text, err := json.Marshal(st)
		if err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{
			Content:           []mcp.Content{&mcp.TextContent{Text: string(text)}},
			StructuredContent: st,
		}, nil
	}
}

func statusOf(rec Record) (CallStatus, error) {
	switch rec.State {
	case Free:
		return CallStatus{Status: "not_found"}, nil
	case InFlight:
		return CallStatus{Status: "in_progress"}, nil
	case Lapsed:
		return CallStatus{Status: "unknown"}, nil
	case Done:
		switch {
		case isUnknown(rec.Result):
			return CallStatus{Status: "unknown"}, nil
		case bytes.Equal(rec.Result, resultNotKept):
			return CallStatus{Status: "result_not_kept"}, nil
		}
		canon, err := jcs.Transform(rec.Result)
		if err != nil {
			return CallStatus{}, fmt.Errorf("idempotency: stored result: %w", err)
		}
		sum := sha256.Sum256(canon)
		return CallStatus{Status: "completed", Result: rec.Result, Digest: hex.EncodeToString(sum[:])}, nil
	}
	return CallStatus{}, fmt.Errorf("idempotency: store returned state %v", rec.State)
}

// ErrNotUnknown is returned by [ResolveOutcome] for a key whose outcome is not
// unknown.
var ErrNotUnknown = errors.New("idempotency: the outcome of this key is not unknown")

// ResolveOutcome settles a call whose outcome is unknown, for an operator who
// found out what happened. Later calls with the key get res. If res is nil the
// call did not happen: the key is forgotten, and the next call with it runs.
// scope is what [DedupeOptions.Scope] returned for the caller, and ttl is
// [DedupeOptions.TTL], or 0 for its default.
func ResolveOutcome(ctx context.Context, store Store, scope, key string, res *mcp.CallToolResult, ttl time.Duration) error {
	opts := DedupeOptions{TTL: ttl}
	opts.defaults()
	var data []byte
	if res != nil {
		var err error
		if data, err = json.Marshal(res); err != nil {
			return fmt.Errorf("idempotency: marshal result: %w", err)
		}
	}
	sk := storeKey(scope, key)
	rec, err := store.Lookup(ctx, sk)
	switch {
	case err != nil:
		return err
	case rec.State == Done && isUnknown(rec.Result):
		err = store.Resolve(ctx, sk, rec.Result, data, opts.TTL)
	case rec.State == Lapsed:
		// No retry has come since the holder vanished.
		held, aErr := store.Acquire(ctx, sk, rec.Fingerprint, opts.Lease, opts.TTL)
		switch {
		case aErr != nil:
			return aErr
		case held.State != Acquired:
			return ErrNotUnknown
		case res == nil:
			err = store.Release(ctx, sk, held.Token)
		default:
			err = store.Complete(ctx, sk, held.Token, data, opts.TTL)
		}
	default:
		return ErrNotUnknown
	}
	if errors.Is(err, ErrNotHolder) {
		return ErrNotUnknown
	}
	return err
}
