package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// deadProcessStore stands in for a store whose first holder's process died:
// once dead is set, that holder's renewals and writes never arrive.
type deadProcessStore struct {
	*MemoryStore
	mu    sync.Mutex
	dead  bool
	first string
}

func (s *deadProcessStore) Acquire(ctx context.Context, key, fp string, lease time.Duration) (Record, error) {
	r, err := s.MemoryStore.Acquire(ctx, key, fp, lease)
	s.mu.Lock()
	if s.first == "" && r.State == Acquired {
		s.first = r.Token
	}
	s.mu.Unlock()
	return r, err
}

func (s *deadProcessStore) gone(token string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dead && token == s.first
}

var errDead = errors.New("process is dead")

func (s *deadProcessStore) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	if s.gone(token) {
		return errDead
	}
	return s.MemoryStore.Extend(ctx, key, token, lease)
}

func (s *deadProcessStore) Complete(ctx context.Context, key, token string, r []byte, ttl time.Duration) error {
	if s.gone(token) {
		return errDead
	}
	return s.MemoryStore.Complete(ctx, key, token, r, ttl)
}

func (s *deadProcessStore) Release(ctx context.Context, key, token string) error {
	if s.gone(token) {
		return errDead
	}
	return s.MemoryStore.Release(ctx, key, token)
}

// TestCrashPoints kills the first attempt's process at each point of a call's
// life, lets its lease lapse, and retries with the same key. It checks, for
// each takeover policy and kind of handler, how many times the side effect
// happened and what the caller was told.
func TestCrashPoints(t *testing.T) {
	type handlerKind string
	const (
		naive handlerKind = "naive"     // acts every time it runs
		keyed handlerKind = "key-aware" // passes the key downstream, which acts once per key
	)
	points := []string{"before-acquire", "after-acquire", "after-effect", "after-complete"}
	var table []string
	for _, policy := range []TakeoverPolicy{TakeoverUnknown, TakeoverRerun} {
		for _, kind := range []handlerKind{naive, keyed} {
			for _, point := range points {
				effects, told := crashOnce(t, policy, kind == keyed, point)
				pname := map[TakeoverPolicy]string{TakeoverUnknown: "unknown", TakeoverRerun: "rerun"}[policy]
				table = append(table, fmt.Sprintf("| %-7s | %-9s | %-14s | %d | %s |", pname, kind, point, effects, told))

				// Invariants. With the default policy nothing ever acts
				// twice. With rerun, only a handler that is not key-aware
				// can, and only when it died after acting.
				dup := effects > 1
				switch {
				case policy == TakeoverUnknown && dup,
					policy == TakeoverRerun && kind == keyed && dup:
					t.Errorf("%s/%s/%s: side effect ran %d times", pname, kind, point, effects)
				case policy == TakeoverRerun && kind == naive && point == "after-effect" && !dup:
					t.Errorf("rerun/naive/after-effect: want the documented duplicate, got %d effect(s)", effects)
				}
				if effects == 0 && told == "executed" {
					t.Errorf("%s/%s/%s: told executed but nothing ran", pname, kind, point)
				}
			}
		}
	}
	t.Log("\n| policy  | handler   | crash point    | effects | retry is told |\n" + strings.Join(table, "\n"))
}

func crashOnce(t *testing.T, policy TakeoverPolicy, keyAware bool, point string) (effects int, told string) {
	t.Helper()
	now := time.Unix(1_800_000_000, 0)
	var clockMu sync.Mutex
	mem := NewMemoryStore()
	mem.SetClock(func() time.Time { clockMu.Lock(); defer clockMu.Unlock(); return now })
	store := &deadProcessStore{MemoryStore: mem}

	var downstream sync.Map // key -> struct{}, for the key-aware handler
	var acted atomic.Int64
	block := make(chan struct{})
	defer close(block)
	var attempt atomic.Int64
	handler := func(ctx context.Context, _ string, _ mcp.Request) (mcp.Result, error) {
		first := attempt.Add(1) == 1
		if first && point == "after-acquire" {
			<-block // dies before acting
		}
		info, _ := InfoFromContext(ctx)
		if _, seen := downstream.LoadOrStore(info.Key, struct{}{}); !keyAware || !seen {
			acted.Add(1)
		}
		if first && point == "after-effect" {
			<-block // dies after acting, before the result is stored
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
	}
	mw := Dedupe(store, DedupeOptions{Scope: SingleTenant, Lease: 10 * time.Second,
		InFlightWait: 10 * time.Millisecond, Takeover: policy})(handler)
	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Name: "charge",
		Arguments: json.RawMessage(`{"order_id":"o1"}`), Meta: mcp.Meta{MetaKey: "k1"}}}
	ctx := context.Background()

	switch point {
	case "before-acquire":
		// The request never reached the store.
	case "after-complete":
		mw(ctx, "tools/call", req) // finished; only the response was lost
	default:
		started := make(chan struct{})
		go func() { close(started); mw(ctx, "tools/call", req) }()
		<-started
		for mem.Len() == 0 { // wait until the first attempt holds the key
			time.Sleep(time.Millisecond)
		}
		if point == "after-effect" {
			for acted.Load() == 0 {
				time.Sleep(time.Millisecond)
			}
		}
	}
	if point == "after-acquire" || point == "after-effect" {
		store.mu.Lock()
		store.dead = true // the first attempt's process is gone
		store.mu.Unlock()
	}
	clockMu.Lock()
	now = now.Add(11 * time.Second)
	clockMu.Unlock()

	res, err := mw(ctx, "tools/call", req)
	var we *jsonrpc.Error
	switch {
	case err == nil:
		told = fmt.Sprint(res.(*mcp.CallToolResult).Meta[MetaStatus])
	case errors.As(err, &we) && we.Code == CodeOutcomeUnknown:
		told = "outcome unknown"
	default:
		told = err.Error()
	}
	return int(acted.Load()), told
}
