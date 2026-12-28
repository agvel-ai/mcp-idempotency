package sqlitestore

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
)

// Changes share a transaction, but not their failures.
func TestOneChangeFailsAlone(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "keys.db"))
	ctx := t.Context()
	token := map[string]string{}
	keys := []string{"small", "big", "other"}
	for _, key := range keys {
		r, err := s.Acquire(ctx, key, "fp", time.Minute, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		token[key] = r.Token
	}
	var pages int
	if err := s.DB().QueryRow(`PRAGMA page_count`).Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DB().Exec(fmt.Sprint(`PRAGMA max_page_count = `, pages+20)); err != nil {
		t.Fatal(err)
	}
	conn, err := s.DB().Conn(ctx) // so that all three have to wait
	if err != nil {
		t.Fatal(err)
	}
	errs := map[string]chan error{}
	for _, key := range keys {
		result := []byte(`{}`)
		if key == "big" {
			result = make([]byte, 10<<20)
		}
		over := make(chan error, 1)
		errs[key] = over
		go func() { over <- s.Complete(ctx, key, token[key], result, time.Hour) }()
	}
	time.Sleep(50 * time.Millisecond)
	conn.Close()
	for _, key := range keys {
		err, want := <-errs[key], idempotency.Done
		if key == "big" {
			want = idempotency.InFlight
		}
		if (err != nil) != (key == "big") {
			t.Errorf("%s: %v", key, err)
		}
		if r, err := s.Lookup(ctx, key); err != nil || r.State != want {
			t.Errorf("%s: %v, want %v (%v)", key, r.State, want, err)
		}
	}
}
