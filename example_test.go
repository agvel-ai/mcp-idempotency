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
	srv := mcp.NewServer(&mcp.Implementation{Name: "payments"}, nil)
	refunds := 0
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "refund",
		Annotations: &mcp.ToolAnnotations{DestructiveHint: new(true)},
	}, func(ctx context.Context, req *mcp.CallToolRequest, in refundIn) (*mcp.CallToolResult, any, error) {
		// Send the key to the payment provider, which then refunds once per
		// key. That is what makes this tool Repeatable.
		_ = idempotency.KeyFromContext(ctx)
		refunds++
		return nil, map[string]any{"refund_id": "re_1"}, nil
	})
	srv.AddReceivingMiddleware(idempotency.Dedupe(idempotency.NewMemoryStore(), idempotency.DedupeOptions{
		// Scope keys by tenant in a server with more than one caller.
		Scope:   idempotency.SingleTenant,
		Effects: map[string]idempotency.Effect{"refund": idempotency.Repeatable},
	}))

	// Client.
	client := mcp.NewClient(&mcp.Implementation{Name: "agent"}, nil)
	client.AddSendingMiddleware(idempotency.Retry(idempotency.RetryOptions{
		MaxAttempts: 5,
		MaxElapsed:  30 * time.Second,
	}))

	ct, st := mcp.NewInMemoryTransports()
	ss, err := srv.Connect(ctx, st, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer ss.Close()
	cs, err := client.Connect(ctx, ct, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer cs.Close()
	// Retry learns from this which tools are writes and which are deduplicated.
	if _, err := cs.ListTools(ctx, nil); err != nil {
		log.Fatal(err)
	}

	// Save the run with the agent's state: restarted, it sends the same key.
	run := idempotency.NewKey()
	call := idempotency.WithKey(ctx, idempotency.StepKey(run, "refund-1"))
	args := refundIn{ChargeID: "ch_123", AmountMinor: 500}
	for range 2 {
		res, err := cs.CallTool(call, &mcp.CallToolParams{Name: "refund", Arguments: args})
		unknown, _ := errors.AsType[*idempotency.OutcomeUnknownError](err)
		switch {
		case unknown != nil:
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

func ExampleStepKey() {
	run := idempotency.NewKey() // made once, and saved with the run

	// Name steps by intent: a restarted run sends the same keys again, and
	// two refunds of the same amount stay two refunds.
	first := idempotency.StepKey(run, "refund-1")
	again := idempotency.StepKey(run, "refund-1")
	second := idempotency.StepKey(run, "refund-2")
	fmt.Println(first == again, first == second)
	// Output: true false
}
