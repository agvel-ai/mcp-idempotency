package idempotency

import (
	"bytes"
	"encoding/json"
	"maps"
	"strconv"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Markers stored in place of a result. Neither is JSON, so no result can
// collide with them.
var (
	unknownPrefix = []byte("idempotency: outcome unknown, fence ")
	resultNotKept = []byte("idempotency: result not kept")
)

// unknownOutcome says that nobody knows what the call that held the key under
// fence did. The fence lets that call, and no other, still put it right.
func unknownOutcome(fence uint64) []byte {
	return strconv.AppendUint(bytes.Clone(unknownPrefix), fence, 10)
}

func isUnknown(stored []byte) bool { return bytes.HasPrefix(stored, unknownPrefix) }

// encode returns what to store for a result, and the event that reports it.
func (c *call) encode(res *mcp.CallToolResult, fence uint64) (data []byte, outcome string) {
	data, err := json.Marshal(res)
	switch {
	case err != nil:
		return unknownOutcome(fence), "unknown"
	case len(data) > c.opts.MaxResultBytes:
		return resultNotKept, "not-kept"
	}
	return data, StatusExecuted
}

func errString(err error, r *mcp.CallToolResult) string {
	if err != nil {
		return err.Error()
	}
	if r != nil {
		for _, c := range r.Content {
			if t, ok := c.(*mcp.TextContent); ok {
				return t.Text
			}
		}
	}
	return "cancelled"
}

// withStatus returns a copy of r whose _meta carries the key and status. It
// never changes r, which the handler may still hold.
func (c *call) withStatus(r *mcp.CallToolResult, status any) *mcp.CallToolResult {
	out := *r
	out.Meta = make(mcp.Meta, len(r.Meta)+2)
	maps.Copy(out.Meta, r.Meta)
	out.Meta[MetaKey] = c.rawKey
	out.Meta[MetaStatus] = status
	return &out
}

// decodeResult restores a stored result. structuredContent is kept as the
// stored bytes and _meta numbers as json.Number, so a replay carries the
// same values as the first answer.
func decodeResult(b []byte) (*mcp.CallToolResult, error) {
	var r mcp.CallToolResult
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, err
	}
	if !bytes.Contains(b, []byte(`"_meta"`)) && !bytes.Contains(b, []byte(`"structuredContent"`)) {
		return &r, nil
	}
	var raw struct {
		Meta json.RawMessage `json:"_meta"`
		SC   json.RawMessage `json:"structuredContent"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return nil, err
	}
	if len(raw.SC) > 0 {
		r.StructuredContent = raw.SC
	}
	if len(raw.Meta) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw.Meta))
		dec.UseNumber()
		var m mcp.Meta
		if err := dec.Decode(&m); err != nil {
			return nil, err
		}
		r.Meta = m
	}
	return &r, nil
}

// retryHint is the data of a [CodeNotStarted] or [CodeInProgress] error.
type retryHint struct {
	RetryAfterMs int64 `json:"retryAfterMs"`
}

func withRetryAfter(code int64, retryAfter time.Duration, msg string) error {
	data, _ := json.Marshal(retryHint{retryAfter.Milliseconds()})
	return &jsonrpc.Error{Code: code, Message: msg, Data: data}
}

// retryAfter reads the retryAfterMs hint from an error.
func retryAfter(e *jsonrpc.Error) time.Duration {
	var hint retryHint
	if len(e.Data) == 0 || json.Unmarshal(e.Data, &hint) != nil || hint.RetryAfterMs < 0 {
		return 0
	}
	return time.Duration(hint.RetryAfterMs) * time.Millisecond
}
