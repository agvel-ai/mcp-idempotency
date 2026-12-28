package idempotency

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// This file runs two or three attempts at one call through Dedupe in every order
// that their steps can take, with crashes, stalls and a lost commit at every
// point, and then a last retry. A step is one call to the store or one act of the tool.

const (
	exploreLease = 30 * time.Second
	exploreKey   = "k"
)

// run is one order of steps.
type exploration struct {
	effect   Effect
	check    bool
	attempts []string // that run at the same time

	choices []int // what to choose at each fork, then 0
	counts  []int // how many choices each fork had
	trace   []string

	mu      sync.Mutex
	pending []*pendingStep
	dead    map[string]bool
	alone   bool // no more forks: every step goes on at once

	store *fakeTxStore
	acts  map[string]int // attempt -> times it acted, outside a transaction
	keyed bool           // the provider has acted for the key
	told  map[string]string

	loseCommit bool // the next commit works, but its answer is lost
}

type pendingStep struct {
	attempt, name string
	resume        chan bool // false: the attempt's process has died
}

var errProcessDead = errors.New("process is dead")

// step waits until the explorer lets this attempt go on.
func (x *exploration) step(attempt, name string) error {
	x.mu.Lock()
	if x.dead[attempt] {
		x.mu.Unlock()
		return errProcessDead
	}
	if x.alone {
		x.mu.Unlock()
		return nil
	}
	p := &pendingStep{attempt: attempt, name: name, resume: make(chan bool)}
	x.pending = append(x.pending, p)
	x.mu.Unlock()
	if !<-p.resume {
		return errProcessDead
	}
	return nil
}

func (x *exploration) choose(n int) int {
	i := len(x.counts)
	x.counts = append(x.counts, n)
	if i < len(x.choices) {
		return x.choices[i]
	}
	x.choices = append(x.choices, 0)
	return 0
}

// steppedStore makes a step of every call an attempt makes to the store.
type steppedStore struct {
	x       *exploration
	attempt string
}

func (s steppedStore) Acquire(ctx context.Context, key, fp string, lease, keep time.Duration) (Record, error) {
	if err := s.x.step(s.attempt, "acquire"); err != nil {
		return Record{}, err
	}
	return s.x.store.Acquire(ctx, key, fp, lease, keep)
}

func (s steppedStore) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	if err := s.x.step(s.attempt, "extend"); err != nil {
		return err
	}
	return s.x.store.Extend(ctx, key, token, lease)
}

func (s steppedStore) Complete(ctx context.Context, key, token string, res []byte, ttl time.Duration) error {
	if err := s.x.step(s.attempt, "complete"); err != nil {
		return err
	}
	return s.x.store.Complete(ctx, key, token, res, ttl)
}

func (s steppedStore) Release(ctx context.Context, key, token string) error {
	if err := s.x.step(s.attempt, "release"); err != nil {
		return err
	}
	return s.x.store.Release(ctx, key, token)
}

func (s steppedStore) Lookup(ctx context.Context, key string) (Record, error) {
	return s.x.store.Lookup(ctx, key)
}

func (s steppedStore) Resolve(ctx context.Context, key string, old, res []byte, ttl time.Duration) error {
	if err := s.x.step(s.attempt, "resolve"); err != nil {
		return err
	}
	return s.x.store.Resolve(ctx, key, old, res, ttl)
}

func (s steppedStore) Begin(ctx context.Context, key, fp string, lease, keep time.Duration) (Record, Tx, error) {
	if err := s.x.step(s.attempt, "begin"); err != nil {
		return Record{}, nil, err
	}
	rec, tx, err := s.x.store.Begin(ctx, key, fp, lease, keep)
	if tx == nil {
		return rec, nil, err
	}
	return rec, steppedTx{tx, s}, err
}

type steppedTx struct {
	Tx
	s steppedStore
}

func (tx steppedTx) Commit(ctx context.Context, res []byte) error {
	if err := tx.s.x.step(tx.s.attempt, "commit"); err != nil {
		tx.Tx.Rollback() // the database notices that the connection is gone
		return err
	}
	return tx.Tx.Commit(ctx, res)
}

// attempt sends the call once and notes what the caller is told.
func (x *exploration) attempt(ctx context.Context, name string) {
	tool := func(ctx context.Context, _ string, req mcp.Request) (mcp.Result, error) {
		if err := x.step(name, "act"); err != nil {
			return nil, err
		}
		x.mu.Lock()
		switch {
		case x.effect == Transactional:
			x.store.write(storeKey("single-tenant", exploreKey))
		case x.effect == Repeatable && x.keyed: // the provider acts once per key
		case ctx.Err() != nil: // told to stop in time
			x.mu.Unlock()
			return nil, ctx.Err()
		default:
			x.acts[name]++
			x.keyed = true
		}
		x.mu.Unlock()
		if err := x.step(name, "return"); err != nil {
			return nil, err
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
	}
	opts := DedupeOptions{Scope: SingleTenant, Lease: exploreLease, InFlightWait: 5 * time.Second,
		Effects: map[string]Effect{"charge": x.effect}}
	if x.check {
		opts.Check = func(context.Context, *mcp.CallToolRequest, CallInfo) (Verdict, error) {
			if err := x.step(name, "check"); err != nil {
				return Verdict{}, err
			}
			x.mu.Lock()
			defer x.mu.Unlock()
			if x.keyed {
				return Verdict{Finding: Happened, Result: &mcp.CallToolResult{}}, nil
			}
			// It can only be ruled out once nobody is left who could act.
			for _, other := range x.attempts {
				if other != name && !x.dead[other] && x.told[other] == "" {
					return Verdict{}, nil
				}
			}
			return Verdict{Finding: DidNotHappen}, nil
		}
	}
	res, err := Dedupe(steppedStore{x, name}, opts)(tool)(ctx, "tools/call", &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{
		Name: "charge", Arguments: json.RawMessage(`{}`), Meta: mcp.Meta{MetaKey: exploreKey}}})

	x.mu.Lock()
	defer x.mu.Unlock()
	we, _ := errors.AsType[*jsonrpc.Error](err)
	switch {
	case x.dead[name]:
		x.told[name] = "nothing"
	case err == nil:
		x.told[name] = fmt.Sprint(res.(*mcp.CallToolResult).Meta[MetaStatus])
	case we != nil:
		x.told[name] = map[int64]string{CodeNotStarted: "not started", CodeInProgress: "in progress", CodeOutcomeUnknown: "unknown"}[we.Code]
	}
	if x.told[name] == "" {
		x.told[name] = "error: " + err.Error()
	}
}

// explore runs one order of steps to its end.
func (x *exploration) explore(maxCrashes, maxLapses int) {
	x.store = newFakeTxStore()
	x.store.commitFails = func() (bool, error) {
		if x.loseCommit {
			x.loseCommit = false
			return true, errors.New("connection lost")
		}
		return true, nil
	}
	x.dead, x.acts, x.told = map[string]bool{}, map[string]int{}, map[string]string{}
	ctx := context.Background()
	for _, name := range x.attempts {
		go x.attempt(ctx, name)
	}
	crashes, lapses, lost := 0, 0, 0
	for {
		synctest.Wait()
		x.mu.Lock()
		pending := slices.Clone(x.pending)
		over := len(x.told) == len(x.attempts)
		x.mu.Unlock()
		if over && len(pending) == 0 {
			break
		}
		// Which goroutine came first does not matter, so it must not show.
		slices.SortFunc(pending, func(a, b *pendingStep) int {
			return strings.Compare(a.attempt+a.name, b.attempt+b.name)
		})
		type option struct {
			name string
			do   func()
		}
		var options []option
		crashable := map[string]bool{}
		for _, p := range pending {
			options = append(options, option{p.attempt + " " + p.name, func() { x.resume(p, true) }})
			if p.name == "commit" && lost == 0 {
				options = append(options, option{p.attempt + " commit, answer lost", func() { lost++; x.loseCommit = true; x.resume(p, true) }})
			}
			if crashes < maxCrashes && !crashable[p.attempt] {
				crashable[p.attempt] = true
				options = append(options, option{p.attempt + " dies before " + p.name, func() {
					crashes++
					x.mu.Lock()
					x.dead[p.attempt] = true
					x.mu.Unlock()
					for _, q := range pending {
						if q.attempt == p.attempt {
							x.resume(q, false)
						}
					}
				}})
			}
		}
		if len(pending) == 0 || lapses < maxLapses {
			options = append(options, option{"a lease passes", func() {
				if len(pending) > 0 {
					lapses++
				}
				time.Sleep(exploreLease + time.Second)
			}})
		}
		o := options[x.choose(len(options))]
		x.trace = append(x.trace, o.name)
		o.do()
	}
	// A last retry, long after, with nobody in its way.
	x.mu.Lock()
	x.alone = true
	x.mu.Unlock()
	time.Sleep(2 * exploreLease)
	x.attempt(ctx, "last")
}

func (x *exploration) resume(p *pendingStep, alive bool) {
	x.mu.Lock()
	x.pending = slices.DeleteFunc(x.pending, func(q *pendingStep) bool { return q == p })
	x.mu.Unlock()
	p.resume <- alive
}

// broken says what is wrong with how it ended, if anything is.
func (x *exploration) broken() string {
	acts := x.store.committed()
	for _, n := range x.acts {
		acts += n
	}
	if acts > 1 {
		return fmt.Sprintf("acted %d times", acts)
	}
	for name, told := range x.told {
		switch told {
		case StatusExecuted, StatusReplayed:
			if acts != 1 {
				return name + " was told " + told + ", but nothing happened"
			}
		case "not started":
			if x.acts[name] != 0 {
				return name + " was told that nothing happened, but it acted"
			}
		case StatusUnrecorded, "unknown", "in progress", "nothing":
		default:
			return name + " was told " + told
		}
	}
	last := x.told["last"]
	switch {
	case last == "in progress" || last == "not started" || last == StatusUnrecorded:
		return "the last retry was told " + last
	case last == "unknown" && (x.effect != OneShot || x.check):
		return "the outcome stayed unknown"
	}
	return ""
}

// EXPLORE=full allows more crashes and stalls per order: about half a million
// orders instead of tens of thousands.
func TestEveryInterleaving(t *testing.T) {
	full := os.Getenv("EXPLORE") == "full"
	for _, tc := range []struct {
		name            string
		effect          Effect
		check           bool
		attempts        int
		crashes, lapses int
	}{
		{"one-shot", OneShot, false, 2, 2, 2},
		{"one-shot with check", OneShot, true, 2, 2, 2},
		{"repeatable", Repeatable, false, 2, 2, 2},
		{"transactional", Transactional, false, 2, 2, 4},
		{"three one-shot", OneShot, false, 3, 1, 1},
		{"three one-shot with check", OneShot, true, 3, 1, 1},
		{"three repeatable", Repeatable, false, 3, 1, 1},
		{"three transactional", Transactional, false, 3, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if !full {
				if tc.attempts > 2 {
					t.Skip("EXPLORE=full runs it")
				}
				tc.crashes, tc.lapses = 1, 1
			}
			var choices []int
			runs, tolds := 0, map[string]int{}
			start := time.Now()
			for {
				x := &exploration{effect: tc.effect, check: tc.check, attempts: []string{"first", "second", "third"}[:tc.attempts], choices: choices}
				synctest.Test(t, func(t *testing.T) { x.explore(tc.crashes, tc.lapses) })
				runs++
				tolds[x.told["last"]]++
				if why := x.broken(); why != "" {
					t.Fatalf("%s\nsteps:\n  %s\ntold: %v", why, strings.Join(x.trace, "\n  "), x.told)
				}
				// The next order: change the last fork that has a choice left.
				i := len(x.counts) - 1
				for i >= 0 && x.choices[i]+1 >= x.counts[i] {
					i--
				}
				if i < 0 {
					break
				}
				choices = append(slices.Clone(x.choices[:i]), x.choices[i]+1)
			}
			t.Logf("%d orders in %v; the last retry was told %v", runs, time.Since(start).Round(time.Millisecond), tolds)
		})
	}
}
