package idempotency_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type refundIn struct {
	ChargeID    string `json:"charge_id"`
	AmountMinor int64  `json:"amount_minor"`
}

// A server marks its tool as a write and installs Dedupe. A client installs
// Retry. The client attaches a key to every write, the server runs each key
// once and replays the stored result to any retry.
func Example() {
	ctx := context.Background()

	// Server.
	caps := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	idempotency.Advertise(caps)
	srv := mcp.NewServer(&mcp.Implementation{Name: "payments"}, &mcp.ServerOptions{Capabilities: caps})
	refunds := 0
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "refund",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: ptr(true)},
	}, func(ctx context.Context, req *mcp.CallToolRequest, in refundIn) (*mcp.CallToolResult, any, error) {
		// Pass the key on to the payment provider too, so a crash between
		// its side effect and the store's write is still safe.
		_ = idempotency.KeyFromContext(ctx)
		refunds++
		return nil, map[string]any{"refund_id": "re_1"}, nil
	})
	srv.AddReceivingMiddleware(idempotency.Dedupe(idempotency.NewMemoryStore(), idempotency.DedupeOptions{}))

	// Client.
	client := mcp.NewClient(&mcp.Implementation{Name: "agent"}, nil)
	client.AddSendingMiddleware(idempotency.Retry(idempotency.RetryOptions{
		MaxAttempts: 5,
		MaxElapsed:  30 * time.Second,
	}))

	ct, st := mcp.NewInMemoryTransports()
	ss, _ := srv.Connect(ctx, st, nil)
	defer ss.Close()
	cs, err := client.Connect(ctx, ct, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer cs.Close()
	cs.ListTools(ctx, nil) // lets Retry learn each tool's annotations

	// The agent supplies the key, so a restarted run reuses it.
	call := idempotency.WithKey(ctx, "refund-ch_123")
	args := refundIn{ChargeID: "ch_123", AmountMinor: 500}
	for range 2 {
		res, err := cs.CallTool(call, &mcp.CallToolParams{Name: "refund", Arguments: args})
		var unknown *idempotency.OutcomeUnknownError
		switch {
		case errors.As(err, &unknown):
			// Retries ran out with no answer. Reconcile with the same key
			// later; never call again with a new one.
			fmt.Println("unknown outcome for", unknown.Key)
		case err != nil:
			log.Fatal(err)
		default:
			fmt.Println(res.Meta[idempotency.MetaStatus])
		}
	}
	fmt.Println("refunds:", refunds)
	// Output:
	// executed
	// replayed
	// refunds: 1
}

func ExampleDeriveKey() {
	// The same run, tool and arguments give the same key, whatever the
	// order of fields or how a number is written.
	a, _ := idempotency.DeriveKey("run-42", "refund", map[string]any{"charge_id": "ch_1", "amount_minor": 500})
	b, _ := idempotency.DeriveKey("run-42", "refund", map[string]any{"amount_minor": 5e2, "charge_id": "ch_1"})
	fmt.Println(a == b, len(a))
	// Output: true 37
}

func ptr[T any](v T) *T { return &v }
