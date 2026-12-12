package idempotency

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/ashwingopalsamy/mcp-idempotency/faults"
)

// runOrders charges n distinct orders with the given concurrency and
// returns how many calls failed and how many ended with an unknown outcome.
func runOrders(t *testing.T, h *harness, s setup, n, workers int) (failed, unknown int) {
	t.Helper()
	cs := h.connect(t, s)
	var f, u atomic.Int64
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				_, err := cs.CallTool(context.Background(), callCharge(fmt.Sprintf("o%d", i)))
				if err != nil {
					f.Add(1)
					if errors.Is(err, ErrOutcomeUnknown) {
						u.Add(1)
					}
				}
			}
		}()
	}
	for i := range n {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	return int(f.Load()), int(u.Load())
}

var lossy = faults.Rates{Drop: 0.1, LoseResponse: 0.25}

// The headline property: under heavy request and response loss, every
// order is charged exactly once and every call succeeds.
func TestExactlyOnceUnderFaults(t *testing.T) {
	const n = 400
	h := newHarness()
	inj := faults.New(lossy, 7)
	failed, _ := runOrders(t, h, setup{
		dedupe: true, advertise: true, faults: inj,
		retry: fast(RetryOptions{MaxAttempts: 12}),
	}, n, 16)
	c := inj.Counts()
	t.Logf("calls %d, dropped %d, lost responses %d", c.Calls, c.Dropped, c.LostResponses)
	if failed != 0 {
		t.Fatalf("%d calls failed", failed)
	}
	if d := h.ledger.duplicates(); d != 0 {
		t.Fatalf("%d duplicate charges", d)
	}
	if got := h.ledger.orders(); got != n {
		t.Fatalf("%d orders charged, want %d", got, n)
	}
	if c.LostResponses == 0 {
		t.Fatal("no responses were lost; the test proves nothing")
	}
}

// Without server dedupe, a client that retries writes blindly charges twice.
func TestBlindRetryDuplicates(t *testing.T) {
	h := newHarness()
	failed, _ := runOrders(t, h, setup{
		faults: faults.New(lossy, 7),
		retry:  fast(RetryOptions{MaxAttempts: 12, Tools: map[string]ToolPolicy{"charge": {Idempotent: true}}}),
	}, 400, 16)
	if failed != 0 {
		t.Fatalf("%d failed", failed)
	}
	if h.ledger.duplicates() == 0 {
		t.Fatal("expected duplicate charges from blind retries")
	}
}

// Without server dedupe, Retry refuses to resend writes: no duplicates, but
// lost responses surface as unknown outcomes the agent must reconcile.
func TestNoDedupeNoDuplicates(t *testing.T) {
	h := newHarness()
	failed, unknown := runOrders(t, h, setup{
		faults: faults.New(lossy, 7),
		retry:  fast(RetryOptions{MaxAttempts: 12}),
	}, 400, 16)
	if h.ledger.duplicates() != 0 {
		t.Fatal("duplicates without blind retry")
	}
	if unknown == 0 || unknown != failed {
		t.Fatalf("failed %d, unknown %d", failed, unknown)
	}
}
