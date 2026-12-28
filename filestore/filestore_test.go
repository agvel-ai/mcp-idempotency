//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package filestore_test

import (
	"fmt"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/filestore"
	"github.com/ashwingopalsamy/mcp-idempotency/storetest"
)

func open(t testing.TB, dir string) *filestore.Store {
	t.Helper()
	s, err := filestore.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) idempotency.Store {
		return open(t, filepath.Join(t.TempDir(), "keys [1?"))
	})
}

// The same with a file for each change, so that no two are in the same place by chance.
func TestStoreInManyFiles(t *testing.T) {
	t.Cleanup(filestore.SetSegmentSize(1))
	storetest.Run(t, func(t *testing.T) idempotency.Store {
		return open(t, filepath.Join(t.TempDir(), "keys"))
	})
}

func BenchmarkStore(b *testing.B) {
	s := open(b, filepath.Join(b.TempDir(), "keys"))
	i := 0
	for b.Loop() {
		i++
		call(b, s, fmt.Sprint("k", i))
	}
}

func BenchmarkStoreParallel(b *testing.B) {
	s := open(b, filepath.Join(b.TempDir(), "keys"))
	var n atomic.Int64
	b.SetParallelism(2)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			call(b, s, fmt.Sprint("k", n.Add(1)))
		}
	})
}

func call(b *testing.B, s *filestore.Store, key string) {
	r, err := s.Acquire(b.Context(), key, "fp", time.Minute, time.Hour)
	if err == nil {
		err = s.Complete(b.Context(), key, r.Token, []byte(`{}`), time.Hour)
	}
	if err != nil {
		b.Error(err)
	}
}
