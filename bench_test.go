package idempotency

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Round trips over in-memory transports, so the numbers show the cost the
// middleware adds, not network time.
func BenchmarkCall(b *testing.B) {
	cases := []struct {
		name  string
		s     setup
		tool  string
		write bool
	}{
		{"read/plain", setup{}, "get_balance", false},
		{"read/retry", setup{retry: &RetryOptions{}}, "get_balance", false},
		{"write/plain", setup{}, "charge", true},
		{"write/retry+dedupe", setup{dedupe: true, advertise: true, retry: &RetryOptions{}}, "charge", true},
	}
	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			h := newHarness()
			cs := h.connect(b, c.s)
			ctx := context.Background()
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				args := map[string]any{"account": "a"}
				if c.write {
					args = chargeArgs(fmt.Sprint(i))
				}
				i++
				if _, err := cs.CallTool(ctx, &mcp.CallToolParams{Name: c.tool, Arguments: args}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkReplay(b *testing.B) {
	h := newHarness()
	cs := h.connect(b, setup{dedupe: true})
	ctx := context.Background()
	p := &mcp.CallToolParams{Name: "charge", Arguments: chargeArgs("o1"), Meta: mcp.Meta{MetaKey: "k"}}
	cs.CallTool(ctx, p)
	b.ReportAllocs()
	for b.Loop() {
		if _, err := cs.CallTool(ctx, p); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFingerprint(b *testing.B) {
	for _, n := range []int{0, 1 << 10, 16 << 10} {
		args := map[string]any{"order_id": "o1", "amount_minor": 1250, "note": strings.Repeat("x", n)}
		b.Run(fmt.Sprintf("note=%dB", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := Fingerprint("charge", args); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDeriveKey(b *testing.B) {
	args := chargeArgs("o1")
	b.ReportAllocs()
	for b.Loop() {
		DeriveKey("run-42", "charge", args)
	}
}

func BenchmarkMemoryStore(b *testing.B) {
	s := NewMemoryStore()
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			k := fmt.Sprintf("k%p-%d", pb, i)
			i++
			r, _ := s.Acquire(ctx, k, "fp", time.Minute)
			s.Complete(ctx, k, r.Token, []byte(`{}`), time.Minute)
		}
	})
}
