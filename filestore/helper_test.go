//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package filestore

import (
	"os"
	"testing"

	"github.com/agvel-ai/mcp-idempotency"
)

func openStore(t testing.TB, dir string) *Store {
	t.Helper()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// fact is what a caller was told about a key.
type fact struct {
	state  idempotency.State
	result string
	fence  uint64 // or 0 if the caller does not know it
}

var free = fact{state: idempotency.Free}

func (a fact) is(b fact) bool {
	return a.state == b.state && a.result == b.result && (a.fence == 0 || a.fence == b.fence)
}

func check(t *testing.T, s *Store, told map[string]fact) {
	t.Helper()
	for key, f := range told {
		if r, err := s.Lookup(t.Context(), key); err != nil || r.State != f.state || string(r.Result) != f.result {
			t.Errorf("%s: %v %q (%v), but a caller was told %v %q", key, r.State, r.Result, err, f.state, f.result)
		}
	}
}

func noSync(*os.File) error { return nil }

// setSegmentSize sets the size of new segments until reset is called.
func setSegmentSize(n int64) (reset func()) {
	old := segmentSize
	segmentSize = n
	return func() { segmentSize = old }
}
