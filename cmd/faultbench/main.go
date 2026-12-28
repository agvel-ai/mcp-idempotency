// Command faultbench charges orders through an MCP tool while dropping
// requests and losing responses, and counts what each retry strategy does
// to the ledger. Faults are seeded, so the network table is reproducible;
// the slow-handler table depends on timing as well.
//
//	go run ./cmd/faultbench -orders 1000 -drop 0.1 -lose 0.2 -seeds 5
//	go run ./cmd/faultbench -drop 0 -lose 0 -slow 20ms -timeout 10ms
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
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

// addOnce charges an order only if it was never charged: a tool whose own
// backend deduplicates by a natural key.
func (l *ledger) addOnce(order string) {
	l.mu.Lock()
	if l.n[order] == 0 {
		l.n[order] = 1
	}
	l.mu.Unlock()
}

func (l *ledger) stats() (charged, dups int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.n {
		charged++
		dups += c - 1
	}
	return charged, dups
}

type strategy struct {
	name    string
	retry   *idempotency.RetryOptions
	dedupe  bool
	natural bool // the tool deduplicates by order id itself
}

type scenario struct {
	rates   faults.Rates
	slow    time.Duration // every third order's handler takes this long after charging
	timeout time.Duration // per-attempt timeout on the client
}

type result struct {
	ok, unknown, failed, charged, dups int
	sends                              int64
}

func run(s strategy, orders, workers int, sc scenario, seed uint64) (result, error) {
	ctx := context.Background()
	l := &ledger{n: map[string]int{}}

	srv := newServer(s, sc, l)

	inj := faults.New(sc.rates, seed)
	var sends atomic.Int64
	count := func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method == "tools/call" {
				sends.Add(1)
			}
			return next(ctx, method, req)
		}
	}
	var mws []mcp.Middleware
	if s.retry != nil {
		o := *s.retry
		o.Seed = seed
		o.AttemptTimeout = sc.timeout
		mws = append(mws, idempotency.Retry(o))
	}
	cs, closeSession, err := connect(ctx, srv, append(mws, count, inj.Middleware())...)
	if err != nil {
		return result{}, err
	}
	defer closeSession()

	var ok, unknown, failed atomic.Int64
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range jobs {
				cctx, cancel := ctx, context.CancelFunc(func() {})
				if s.retry == nil && sc.timeout > 0 {
					cctx, cancel = context.WithTimeout(ctx, sc.timeout)
				}
				_, err := cs.CallTool(cctx, &mcp.CallToolParams{Name: "charge",
					Arguments: chargeIn{OrderID: fmt.Sprintf("o%d", i), AmountMinor: 1250}})
				cancel()
				switch {
				case err == nil:
					ok.Add(1)
				case errors.Is(err, idempotency.ErrOutcomeUnknown):
					unknown.Add(1)
				default:
					failed.Add(1)
				}
			}
		})
	}
	for i := range orders {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	charged, dups := l.stats()
	return result{int(ok.Load()), int(unknown.Load()), int(failed.Load()), charged, dups, sends.Load()}, nil
}

// newServer builds the server with the "charge" tool, behind Dedupe if the
// strategy uses it.
func newServer(s strategy, sc scenario, l *ledger) *mcp.Server {
	caps := &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}}
	srv := mcp.NewServer(&mcp.Implementation{Name: "payments"}, &mcp.ServerOptions{Capabilities: caps})
	mcp.AddTool(srv, &mcp.Tool{Name: "charge", Annotations: &mcp.ToolAnnotations{DestructiveHint: new(true)}},
		func(ctx context.Context, req *mcp.CallToolRequest, in chargeIn) (*mcp.CallToolResult, any, error) {
			if s.natural {
				l.addOnce(in.OrderID)
			} else {
				l.add(in.OrderID)
			}
			var n int
			fmt.Sscanf(in.OrderID, "o%d", &n)
			if sc.slow > 0 && n%3 == 0 {
				// Charged; now writing the receipt. A caller that gives up
				// cancels this, and the handler reports the cancellation.
				select {
				case <-time.After(sc.slow):
				case <-ctx.Done():
					return nil, nil, ctx.Err()
				}
			}
			return nil, nil, nil
		})
	if s.dedupe {
		srv.AddReceivingMiddleware(idempotency.Dedupe(idempotency.NewMemoryStore(), idempotency.DedupeOptions{Scope: idempotency.SingleTenant}))
	}
	return srv
}

// connect joins a new client, sending through mws, to srv in memory.
func connect(ctx context.Context, srv *mcp.Server, mws ...mcp.Middleware) (*mcp.ClientSession, func(), error) {
	client := mcp.NewClient(&mcp.Implementation{Name: "agent"}, nil)
	client.AddSendingMiddleware(mws...)
	ct, st := mcp.NewInMemoryTransports()
	ss, err := srv.Connect(ctx, st, nil)
	if err != nil {
		return nil, nil, err
	}
	cs, err := client.Connect(ctx, ct, nil)
	if err != nil {
		ss.Close()
		return nil, nil, err
	}
	closeBoth := func() {
		cs.Close()
		ss.Close()
	}
	if _, err := cs.ListTools(ctx, nil); err != nil {
		closeBoth()
		return nil, nil, err
	}
	return cs, closeBoth, nil
}

func main() {
	orders := flag.Int("orders", 1000, "orders per run")
	workers := flag.Int("workers", 16, "concurrent callers")
	drop := flag.Float64("drop", 0.1, "chance a request is dropped before the server")
	lose := flag.Float64("lose", 0.2, "chance a response is lost after the server ran the call")
	seeds := flag.Int("seeds", 5, "runs per strategy, seeds 1..n")
	attempts := flag.Int("attempts", 8, "max attempts for retrying strategies")
	slow := flag.Duration("slow", 0, "extra time every third charge takes after charging")
	timeout := flag.Duration("timeout", 0, "per-attempt timeout on the client")
	flag.Parse()

	base := idempotency.RetryOptions{MaxAttempts: *attempts, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}
	blind := base
	blind.Tools = map[string]idempotency.ToolPolicy{"charge": {Idempotent: true}}
	strategies := []strategy{
		{name: "no retry", retry: nil},
		{name: "blind retry", retry: &blind},
		{name: "keys, server without Dedupe", retry: &base},
		{name: "keys + Dedupe", retry: &base, dedupe: true},
		{name: "blind retry, tool deduplicates by order id", retry: &blind, natural: true},
	}

	sc := scenario{rates: faults.Rates{Drop: *drop, LoseResponse: *lose}, slow: *slow, timeout: *timeout}
	fmt.Printf("%d orders x %d seeds, %d callers, drop %.0f%%, lose response %.0f%%, up to %d attempts",
		*orders, *seeds, *workers, *drop*100, *lose*100, *attempts)
	if *slow > 0 || *timeout > 0 {
		fmt.Printf(", every third charge %v slower, attempt timeout %v", *slow, *timeout)
	}
	fmt.Print("\n\n")
	fmt.Println("| strategy | succeeded | outcome unknown | other errors | orders charged | duplicate charges | sends per order |")
	fmt.Println("|---|---:|---:|---:|---:|---:|---:|")
	total := *orders * *seeds
	for _, s := range strategies {
		var sum result
		for seed := 1; seed <= *seeds; seed++ {
			r, err := run(s, *orders, *workers, sc, uint64(seed))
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
}

func pct(n, of int) string { return fmt.Sprintf("%.1f%%", 100*float64(n)/float64(of)) }
