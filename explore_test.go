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
// that their steps can take, and then a last retry. In between, processes die,
// leases pass, tools fail or refuse, callers give up and answers to commits get
// lost. A step is one call to the store or one act of the tool.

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
	inTool  map[string]bool               // attempts whose tool has begun and not returned
	gone    map[string]context.CancelFunc // callers that have not given up
	calm    bool                          // nothing went wrong
	alone   bool                          // no more forks: every step goes on at once

	store *fakeTxStore
	acts  map[string]int // attempt -> times it acted, outside a transaction
	keyed bool           // the provider has acted for the key
	told  map[string]string

	loseCommit bool // the next commit works, but its answer is lost
}

type pendingStep struct {
	attempt, name string
	resume        chan verb
}

// verb says how a step goes on.
type verb int

const (
	goOn   verb = iota
	die         // the attempt's process has died
	fail        // the tool fails, though it acted
	refuse      // the tool says that it did nothing
)

var errProcessDead = errors.New("process is dead")

// step waits until the explorer lets this attempt go on.
func (x *exploration) step(attempt, name string) (verb, error) {
	x.mu.Lock()
	if x.dead[attempt] {
		x.mu.Unlock()
		return die, errProcessDead
	}
	if x.alone {
		x.mu.Unlock()
		return goOn, nil
	}
	p := &pendingStep{attempt: attempt, name: name, resume: make(chan verb)}
	x.pending = append(x.pending, p)
	x.mu.Unlock()
	v := <-p.resume
	if v == die {
		return die, errProcessDead
	}
	return v, nil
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
	if _, err := s.x.step(s.attempt, "acquire"); err != nil {
		return Record{}, err
	}
	rec, err := s.x.store.Acquire(ctx, key, fp, lease, keep)
	if err == nil && rec.State == Acquired {
		_, err = s.x.step(s.attempt, "acquired") // the server may stall right after
	}
	return rec, err
}

func (s steppedStore) Extend(ctx context.Context, key, token string, lease time.Duration) error {
	if _, err := s.x.step(s.attempt, "extend"); err != nil {
		return err
	}
	return s.x.store.Extend(ctx, key, token, lease)
}

func (s steppedStore) Complete(ctx context.Context, key, token string, res []byte, ttl time.Duration) error {
	if _, err := s.x.step(s.attempt, "complete"); err != nil {
		return err
	}
	return s.x.store.Complete(ctx, key, token, res, ttl)
}

func (s steppedStore) Release(ctx context.Context, key, token string) error {
	if _, err := s.x.step(s.attempt, "release"); err != nil {
		return err
	}
	return s.x.store.Release(ctx, key, token)
}

func (s steppedStore) Lookup(ctx context.Context, key string) (Record, error) {
	if _, err := s.x.step(s.attempt, "lookup"); err != nil {
		return Record{}, err
	}
	return s.x.store.Lookup(ctx, key)
}

func (s steppedStore) Resolve(ctx context.Context, key string, old Record, res []byte) error {
	if _, err := s.x.step(s.attempt, "resolve"); err != nil {
		return err
	}
	return s.x.store.Resolve(ctx, key, old, res)
}

func (s steppedStore) Begin(ctx context.Context, key, fp string, lease, keep time.Duration) (Record, Tx, error) {
	if _, err := s.x.step(s.attempt, "begin"); err != nil {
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
	if _, err := tx.s.x.step(tx.s.attempt, "commit"); err != nil {
		tx.Tx.Rollback() // the database notices that the connection is gone
		return err
	}
	return tx.Tx.Commit(ctx, res)
}

// attempt sends the call once and notes what the caller is told.
func (x *exploration) attempt(ctx context.Context, name string) {
	set := func(m map[string]bool, v bool) { x.mu.Lock(); m[name] = v; x.mu.Unlock() }
	tool := func(ctx context.Context, _ string, req mcp.Request) (mcp.Result, error) {
		set(x.inTool, true)
		defer set(x.inTool, false)
		switch v, err := x.step(name, "act"); {
		case err != nil:
			return nil, err
		case v == refuse:
			return &mcp.CallToolResult{IsError: true, Meta: mcp.Meta{"retryable": true}}, nil
		case ctx.Err() != nil: // told to stop in time
			return nil, ctx.Err()
		}
		if x.effect == Transactional {
			x.store.write(storeKey("single-tenant", exploreKey), name)
		} else {
			x.mu.Lock()
			if x.effect != Repeatable || !x.keyed { // else the provider acts once per key
				x.acts[name]++
				x.keyed = true
			}
			x.mu.Unlock()
		}
		switch v, err := x.step(name, "return"); {
		case err != nil:
			return nil, err
		case v == fail:
			return nil, errors.New("provider timed out")
		}
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "done"}}}, nil
	}
	opts := DedupeOptions{Scope: SingleTenant, Lease: exploreLease, InFlightWait: 5 * time.Second,
		Effects: map[string]Effect{"charge": x.effect}}
	if x.check {
		opts.Check = func(context.Context, *mcp.CallToolRequest, CallInfo) (Verdict, error) {
			if _, err := x.step(name, "check"); err != nil {
				return Verdict{}, err
			}
			x.mu.Lock()
			defer x.mu.Unlock()
			if x.keyed {
				return Verdict{Finding: Happened, Result: &mcp.CallToolResult{}}, nil
			}
			// It can be ruled out only while no tool is running that could
			// still act. A server that stalls before it runs the tool is for
			// Dedupe to stop: Check cannot know of it.
			for other, in := range x.inTool {
				if in && other != name && !x.dead[other] {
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
	case x.dead[name] || errors.Is(err, context.Canceled):
		x.told[name] = "nothing"
	case err == nil:
		x.told[name] = fmt.Sprint(res.(*mcp.CallToolResult).Meta[MetaStatus])
	case we != nil:
		x.told[name] = map[int64]string{CodeNotStarted: "not started", CodeInProgress: "in progress", CodeOutcomeUnknown: "unknown"}[we.Code]
	}
	if x.told[name] == "" {
		x.told[name] = "error: " + err.Error()
	}
	if t := x.told[name]; (t == StatusExecuted || t == StatusReplayed) && x.total() == 0 {
		x.told[name] = "before anything happened that it was " + t
	} else if t == StatusReleased && x.total() != 0 {
		x.told[name] = "that the call did nothing, but it had acted"
	}
}

// total is how often the call has taken effect.
func (x *exploration) total() int {
	n := x.store.committed()
	for _, a := range x.acts {
		n += a
	}
	return n
}

// explore runs one order of steps to its end.
func (x *exploration) explore(maxFaults, maxLapses int) {
	x.store = newFakeTxStore()
	x.store.commitFails = func() (bool, error) {
		if x.loseCommit {
			x.loseCommit = false
			return true, errors.New("connection lost")
		}
		return true, nil
	}
	x.dead, x.inTool, x.gone = map[string]bool{}, map[string]bool{}, map[string]context.CancelFunc{}
	x.acts, x.told = map[string]int{}, map[string]string{}
	for _, name := range x.attempts {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		x.gone[name] = cancel
		go x.attempt(ctx, name)
	}
	faults, lapses := 0, 0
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
		fault := func(name string, do func()) {
			if faults < maxFaults {
				options = append(options, option{name, func() { faults++; do() }})
			}
		}
		seen := map[string]bool{}
		for _, p := range pending {
			options = append(options, option{p.attempt + " " + p.name, func() { x.resume(p, goOn) }})
			switch p.name {
			case "commit":
				fault(p.attempt+" commit, answer lost", func() { x.loseCommit = true; x.resume(p, goOn) })
			case "act":
				fault(p.attempt+" refuses to act", func() { x.resume(p, refuse) })
			case "return":
				fault(p.attempt+" fails after acting", func() { x.resume(p, fail) })
			}
			if seen[p.attempt] {
				continue
			}
			seen[p.attempt] = true
			fault(p.attempt+" dies before "+p.name, func() {
				x.mu.Lock()
				x.dead[p.attempt] = true
				x.mu.Unlock()
				for _, q := range pending {
					if q.attempt == p.attempt {
						x.resume(q, die)
					}
				}
			})
			if giveUp := x.gone[p.attempt]; giveUp != nil {
				fault(p.attempt+"'s caller gives up before "+p.name, func() {
					giveUp()
					x.gone[p.attempt] = nil
				})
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
	x.calm = faults == 0 && lapses == 0
	// A last retry, long after, with nobody in its way.
	x.mu.Lock()
	x.alone = true
	x.mu.Unlock()
	time.Sleep(2 * exploreLease)
	x.attempt(context.Background(), "last")
}

func (x *exploration) resume(p *pendingStep, v verb) {
	x.mu.Lock()
	x.pending = slices.DeleteFunc(x.pending, func(q *pendingStep) bool { return q == p })
	x.mu.Unlock()
	p.resume <- v
}

// broken says what is wrong with how it ended, if anything is.
func (x *exploration) broken() string {
	if n := x.total(); n > 1 {
		return fmt.Sprintf("acted %d times", n)
	}
	mayStayUnknown := x.effect == OneShot && !x.check && !x.calm
	for name, told := range x.told {
		switch told {
		case StatusExecuted, StatusReplayed: // checked when it was told
		case "not started", StatusReleased:
			if x.acts[name]+x.store.writes[name] != 0 {
				return name + " was told that it did nothing, but it acted"
			}
		case "unknown":
			if !mayStayUnknown {
				return name + " was told that the outcome is unknown, but a retry can find it out"
			}
		case StatusUnrecorded, "in progress", "nothing":
		default:
			return name + " was told " + told
		}
	}
	switch last := x.told["last"]; last {
	case StatusExecuted, StatusReplayed, "unknown":
		return ""
	default:
		return "the last retry was told " + last
	}
}

// EXPLORE=full allows more faults and stalls per order: about half a million
// orders instead of tens of thousands.
func TestEveryInterleaving(t *testing.T) {
	full := os.Getenv("EXPLORE") == "full"
	for _, tc := range []struct {
		name           string
		effect         Effect
		check          bool
		attempts       int
		faults, lapses int
	}{
		{"one-shot", OneShot, false, 2, 2, 1},
		{"one-shot with check", OneShot, true, 2, 2, 1},
		{"repeatable", Repeatable, false, 2, 1, 1},
		{"transactional", Transactional, false, 2, 3, 2},
		{"three one-shot", OneShot, false, 3, 1, 0},
		{"three one-shot with check", OneShot, true, 3, 1, 0},
		{"three repeatable", Repeatable, false, 3, 1, 0},
		{"three transactional", Transactional, false, 3, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if !full {
				if tc.attempts > 2 {
					t.Skip("EXPLORE=full runs it")
				}
				tc.faults, tc.lapses = 1, 1
			}
			var choices []int
			runs, tolds := 0, map[string]int{}
			start := time.Now()
			for {
				x := &exploration{effect: tc.effect, check: tc.check, attempts: []string{"first", "second", "third"}[:tc.attempts], choices: choices}
				synctest.Test(t, func(t *testing.T) { x.explore(tc.faults, tc.lapses) })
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
