// Command faultbench charges orders through an MCP tool while dropping
// requests and losing responses, and counts what each retry strategy does
// to the ledger. Every run is seeded, so the table is reproducible.
//
//	go run ./cmd/faultbench -orders 1000 -drop 0.1 -lose 0.2 -seeds 5
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/faults"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type chargeIn struct {
	OrderID     string `json:"order_id"`
	AmountMinor int64  `json:"amount_minor"`
}

type ledger struct {
	mu sync.Mutex
	n  map[string]int
}

func (l *ledger) add(order string) {
	l.mu.Lock()
	l.n[order]++
	l.mu.Unlock()
}

func (l *ledger) stats() (charged, dups int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.n {
		charged++
		dups += c - 1
	}
	return
}

type strategy struct {
	name   string
	retry  *idempotency.RetryOptions
	dedupe bool
}

type result struct {
	ok, unknown, failed, charged, dups int
	sends                              int64
}

func run(s strategy, orders, workers int, rates faults.Rates, seed uint64) (result, error) {
	ctx := context.Background()
	l := &ledger{n: map[string]int{}}

	caps := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	if s.dedupe {
		idempotency.Advertise(caps)
	}
	srv := mcp.NewServer(&mcp.Implementation{Name: "payments"}, &mcp.ServerOptions{Capabilities: caps})
	destructive := true
	mcp.AddTool(srv, &mcp.Tool{Name: "charge", Annotations: &mcp.ToolAnnotations{DestructiveHint: &destructive}},
		func(ctx context.Context, req *mcp.CallToolRequest, in chargeIn) (*mcp.CallToolResult, any, error) {
			l.add(in.OrderID)
			return nil, nil, nil
		})
	if s.dedupe {
		srv.AddReceivingMiddleware(idempotency.Dedupe(idempotency.NewMemoryStore(), idempotency.DedupeOptions{}))
	}

	inj := faults.New(rates, seed)
	var sends atomic.Int64
	count := func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/call" {
				sends.Add(1)
			}
			return next(ctx, method, req)
		}
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "agent"}, nil)
	var mws []mcp.Middleware
	if s.retry != nil {
		o := *s.retry
		o.Seed = seed
		mws = append(mws, idempotency.Retry(o))
	}
	client.AddSendingMiddleware(append(mws, count, inj.Middleware())...)

	ct, st := mcp.NewInMemoryTransports()
	ss, err := srv.Connect(ctx, st, nil)
	if err != nil {
		return result{}, err
	}
	defer ss.Close()
	cs, err := client.Connect(ctx, ct, nil)
	if err != nil {
		return result{}, err
	}
	defer cs.Close()
	if _, err := cs.ListTools(ctx, nil); err != nil {
		return result{}, err
	}

	var ok, unknown, failed atomic.Int64
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				_, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: "charge",
					Arguments: chargeIn{OrderID: fmt.Sprintf("o%d", i), AmountMinor: 1250}})
				switch {
				case err == nil:
					ok.Add(1)
				case errors.Is(err, idempotency.ErrOutcomeUnknown):
					unknown.Add(1)
				default:
					failed.Add(1)
				}
			}
		}()
	}
	for i := range orders {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	charged, dups := l.stats()
	return result{int(ok.Load()), int(unknown.Load()), int(failed.Load()), charged, dups, sends.Load()}, nil
}

func main() {
	orders := flag.Int("orders", 1000, "orders per run")
	workers := flag.Int("workers", 16, "concurrent callers")
	drop := flag.Float64("drop", 0.1, "chance a request is dropped before the server")
	lose := flag.Float64("lose", 0.2, "chance a response is lost after the server ran the call")
	seeds := flag.Int("seeds", 5, "runs per strategy, seeds 1..n")
	attempts := flag.Int("attempts", 8, "max attempts for retrying strategies")
	flag.Parse()

	base := idempotency.RetryOptions{MaxAttempts: *attempts, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}
	blind := base
	blind.Tools = map[string]idempotency.ToolPolicy{"charge": {Idempotent: true}}
	strategies := []strategy{
		{name: "no retry", retry: nil},
		{name: "blind retry", retry: &blind},
		{name: "keys, server without Dedupe", retry: &base},
		{name: "keys + Dedupe", retry: &base, dedupe: true},
	}

	rates := faults.Rates{Drop: *drop, LoseResponse: *lose}
	fmt.Printf("%d orders x %d seeds, %d callers, drop %.0f%%, lose response %.0f%%, up to %d attempts\n\n",
		*orders, *seeds, *workers, *drop*100, *lose*100, *attempts)
	fmt.Println("| strategy | succeeded | outcome unknown | other errors | orders charged | duplicate charges | sends per order |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|")
	total := *orders * *seeds
	for _, s := range strategies {
		var sum result
		for seed := 1; seed <= *seeds; seed++ {
			r, err := run(s, *orders, *workers, rates, uint64(seed))
			if err != nil {
				log.Fatal(err)
			}
			sum.ok += r.ok
			sum.unknown += r.unknown
			sum.failed += r.failed
			sum.charged += r.charged
			sum.dups += r.dups
			sum.sends += r.sends
		}
		fmt.Printf("| %s | %s | %s | %s | %s | %d | %.2f |\n", s.name,
			pct(sum.ok, total), pct(sum.unknown, total), pct(sum.failed, total), pct(sum.charged, total),
			sum.dups, float64(sum.sends)/float64(total))
	}
	os.Exit(0)
}

func pct(n, of int) string { return fmt.Sprintf("%.1f%%", 100*float64(n)/float64(of)) }
