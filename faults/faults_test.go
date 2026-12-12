package faults

import (
	"context"
	"errors"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func drive(in *Injector, n int) (ran int, errs []error) {
	next := func(context.Context, string, mcp.Request) (mcp.Result, error) {
		ran++
		return &mcp.CallToolResult{}, nil
	}
	h := in.Middleware()(next)
	for range n {
		_, err := h(context.Background(), "tools/call", &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "t"}})
		errs = append(errs, err)
	}
	return ran, errs
}

func TestDeterministic(t *testing.T) {
	_, a := drive(New(Rates{Drop: 0.2, LoseResponse: 0.3}, 42), 200)
	_, b := drive(New(Rates{Drop: 0.2, LoseResponse: 0.3}, 42), 200)
	for i := range a {
		if !errors.Is(a[i], b[i]) && a[i] != b[i] {
			t.Fatalf("call %d: %v vs %v", i, a[i], b[i])
		}
	}
}

func TestLostResponseStillRuns(t *testing.T) {
	in := New(Rates{Drop: 0.2, LoseResponse: 0.3}, 1)
	ran, errs := drive(in, 1000)
	c := in.Counts()
	if c.Calls != 1000 || ran != 1000-c.Dropped {
		t.Fatalf("counts %+v, ran %d", c, ran)
	}
	var d, l int
	for _, err := range errs {
		switch {
		case errors.Is(err, ErrDropped):
			d++
		case errors.Is(err, ErrLostResponse):
			l++
		}
	}
	if d != c.Dropped || l != c.LostResponses {
		t.Fatalf("errors %d/%d, counts %+v", d, l, c)
	}
	if d < 150 || d > 250 || l < 180 || l > 300 {
		t.Fatalf("rates far off: dropped %d, lost %d of 1000", d, l)
	}
}

func TestOnlyAndOtherMethods(t *testing.T) {
	in := New(Rates{Drop: 1}, 1)
	in.Only = map[string]bool{"other": true}
	if _, errs := drive(in, 5); errs[0] != nil {
		t.Fatal("filtered tool was faulted")
	}
	in2 := New(Rates{Drop: 1}, 1)
	h := in2.Middleware()(func(context.Context, string, mcp.Request) (mcp.Result, error) { return nil, nil })
	if _, err := h(context.Background(), "tools/list", nil); err != nil {
		t.Fatal("non-call method was faulted")
	}
}
