package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/sqlitestore"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// crashStore wraps a store so a crashed holder's writes vanish (a dead
// process cannot renew or complete). restart returns the store the next
// process finds: an empty one, the same one, or the same file opened again.
type crashStore struct {
	mu      sync.Mutex
	inner   idempotency.Store
	holder  map[string]string // storeKey -> current holder token
	dead    map[string]bool   // dead tokens
	restart func(idempotency.Store) idempotency.Store
}

func newCrashStore(inner idempotency.Store, restart func(idempotency.Store) idempotency.Store) *crashStore {
	return &crashStore{inner: inner, holder: map[string]string{}, dead: map[string]bool{}, restart: restart}
}

func (s *crashStore) cur() idempotency.Store {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inner
}

func (s *crashStore) isDead(tok string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dead[tok]
}

func (s *crashStore) Acquire(ctx context.Context, key, fp string, lease, keep time.Duration) (idempotency.Record, error) {
	r, err := s.cur().Acquire(ctx, key, fp, lease, keep)
	if err == nil && r.State == idempotency.Acquired {
		s.mu.Lock()
		s.holder[key] = r.Token
		s.mu.Unlock()
	}
	return r, err
}

func (s *crashStore) Extend(ctx context.Context, key, tok string, lease time.Duration) error {
	if s.isDead(tok) {
		return nil
	}
	return s.cur().Extend(ctx, key, tok, lease)
}

func (s *crashStore) Complete(ctx context.Context, key, tok string, res []byte, ttl time.Duration) error {
	if s.isDead(tok) {
		return nil
	}
	return s.cur().Complete(ctx, key, tok, res, ttl)
}

func (s *crashStore) Release(ctx context.Context, key, tok string) error {
	if s.isDead(tok) {
		return nil
	}
	return s.cur().Release(ctx, key, tok)
}

func (s *crashStore) Lookup(ctx context.Context, key string) (idempotency.Record, error) {
	return s.cur().Lookup(ctx, key)
}

func (s *crashStore) Resolve(ctx context.Context, key string, old idempotency.Record, res []byte) error {
	return s.cur().Resolve(ctx, key, old, res)
}

func (s *crashStore) crash(storeKey string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.holder[storeKey]; ok {
		s.dead[t] = true
	}
	s.inner = s.restart(s.inner)
}

// memCrashStore is a crashStore around a MemoryStore, which can also wake
// waiting duplicates.
type memCrashStore struct{ *crashStore }

func (s memCrashStore) Wait(key string) <-chan struct{} {
	return s.cur().(*idempotency.MemoryStore).Wait(key)
}

// mcpretryServer is the library's own Dedupe with durations scaled 1:100.
// scoped keys by tenant; otherwise all callers share SingleTenant.
func mcpretryServer(scoped bool, effect idempotency.Effect) serverFactory {
	return func(env *serverEnv) mcp.Middleware {
		cs := newCrashStore(idempotency.NewMemoryStore(), func(old idempotency.Store) idempotency.Store {
			if env.sc.durable {
				return old
			}
			return idempotency.NewMemoryStore()
		})
		return dedupe(env, cs, memCrashStore{cs}, scoped, effect)
	}
}

// sqliteServer is Dedupe scoped by tenant on a real SQLite file, which each
// crash closes and opens again.
func sqliteServer(env *serverEnv) mcp.Middleware {
	dir, err := os.MkdirTemp("", "rivalbench")
	if err != nil {
		log.Fatal(err)
	}
	open := func() idempotency.Store {
		s, err := sqlitestore.Open(filepath.Join(dir, "keys.db"))
		if err != nil {
			log.Fatal(err)
		}
		return s
	}
	cs := newCrashStore(open(), func(old idempotency.Store) idempotency.Store {
		old.(*sqlitestore.Store).Close()
		return open()
	})
	env.onClose = func() {
		cs.cur().(*sqlitestore.Store).Close()
		os.RemoveAll(dir)
	}
	return dedupe(env, cs, cs, true, idempotency.OneShot)
}

// dedupe installs Dedupe on store, which is cs or a wrapper of it.
func dedupe(env *serverEnv, cs *crashStore, store idempotency.Store, scoped bool, effect idempotency.Effect) mcp.Middleware {
	opts := idempotency.DedupeOptions{Lease: scaled(30 * time.Second), InFlightWait: scaled(5 * time.Second),
		Scope: idempotency.SingleTenant, Effects: map[string]idempotency.Effect{"charge": effect}}
	if scoped {
		opts.Scope = func(_ context.Context, req *mcp.CallToolRequest) string { return tenantOf(req) }
	}
	env.onCrash = func(req *mcp.CallToolRequest) {
		k, _ := keyOf(req)
		s := "single-tenant"
		if scoped {
			s = tenantOf(req)
		}
		cs.crash(fmt.Sprintf("%d:%s|%s", len(s), s, k))
	}
	return idempotency.Dedupe(store, opts)
}
