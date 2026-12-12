// Package faults injects deterministic failures into MCP tool calls, to test
// how an agent and its tools behave when the network loses requests and
// responses. Each injector draws from a seeded generator, so a run with the
// same seed and call order fails the same calls.
package faults

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Injected errors. Neither is a JSON-RPC error, so a client sees them as it
// would see a broken connection: with no answer from the server.
var (
	// ErrDropped: the request never reached the server.
	ErrDropped = errors.New("faults: request dropped before the server")
	// ErrLostResponse: the server ran the call and its response was lost.
	ErrLostResponse = errors.New("faults: response lost after the server ran the call")
)

// Rates are probabilities in [0, 1], applied to tools/call only.
type Rates struct {
	// Drop fails a call before it is sent.
	Drop float64
	// LoseResponse sends a call, lets the server run it, then discards the
	// response. This is the case that makes retries dangerous.
	LoseResponse float64
	// Latency, if set, delays every call by up to this long.
	Latency time.Duration
}

// Counts reports how many faults were injected.
type Counts struct {
	Calls, Dropped, LostResponses int
}

// Injector is client sending middleware that injects faults. Install it
// after (inside) the retry middleware, so each attempt rolls on its own:
//
//	client.AddSendingMiddleware(idempotency.Retry(opts), inj.Middleware())
type Injector struct {
	rates Rates
	// Only, if set, limits faults to the named tools.
	Only map[string]bool

	mu     sync.Mutex
	rng    *rand.Rand
	counts Counts
}

// New returns an injector with the given rates and seed.
func New(r Rates, seed uint64) *Injector {
	return &Injector{rates: r, rng: rand.New(rand.NewPCG(seed, seed^0x5851f42d4c957f2d))}
}

// Counts returns the faults injected so far.
func (in *Injector) Counts() Counts {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.counts
}

type roll struct {
	drop, lose bool
	delay      time.Duration
}

func (in *Injector) roll(tool string) roll {
	in.mu.Lock()
	defer in.mu.Unlock()
	in.counts.Calls++
	if in.Only != nil && !in.Only[tool] {
		return roll{}
	}
	var r roll
	// Always draw the same number of values, so one rate does not shift
	// the sequence of another.
	d, l, lat := in.rng.Float64(), in.rng.Float64(), in.rng.Float64()
	if d < in.rates.Drop {
		r.drop = true
		in.counts.Dropped++
	} else if l < in.rates.LoseResponse {
		r.lose = true
		in.counts.LostResponses++
	}
	if in.rates.Latency > 0 {
		r.delay = time.Duration(lat * float64(in.rates.Latency))
	}
	return r
}

// Middleware returns the client sending middleware.
func (in *Injector) Middleware() mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			if method != "tools/call" {
				return next(ctx, method, req)
			}
			tool := ""
			if p, ok := req.GetParams().(*mcp.CallToolParams); ok && p != nil {
				tool = p.Name
			}
			r := in.roll(tool)
			if r.delay > 0 {
				t := time.NewTimer(r.delay)
				select {
				case <-ctx.Done():
					t.Stop()
					return nil, ctx.Err()
				case <-t.C:
				}
			}
			if r.drop {
				return nil, ErrDropped
			}
			res, err := next(ctx, method, req)
			if r.lose && err == nil {
				return nil, ErrLostResponse
			}
			return res, err
		}
	}
}
