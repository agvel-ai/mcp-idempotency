//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package filestore

import (
	"bufio"
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/agvel-ai/mcp-idempotency"
	"github.com/agvel-ai/mcp-idempotency/storetest"
)

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) idempotency.Store {
		return openStore(t, filepath.Join(t.TempDir(), "keys [1?"))
	})
}

// The same with a file for each change, so that no two are in the same place by chance.
func TestStoreInManyFiles(t *testing.T) {
	t.Cleanup(setSegmentSize(1))
	storetest.Run(t, func(t *testing.T) idempotency.Store {
		return openStore(t, filepath.Join(t.TempDir(), "keys"))
	})
}

// The store does the same as MemoryStore, whatever the order of calls, and though it
// is closed and opened in between.
func TestLikeMemoryStore(t *testing.T) {
	defer setSegmentSize(4 << 10)()
	dir := filepath.Join(t.TempDir(), "keys")
	s := openStore(t, dir)
	s.syncFile = noSync
	model := idempotency.NewMemoryStore()
	ctx := t.Context()
	rng := rand.New(rand.NewPCG(3, 4))
	tokens := map[string][2]string{}
	const lease = time.Hour
	for i := range 20000 {
		key, fp := fmt.Sprint("k", rng.IntN(12)), fmt.Sprint("fp", rng.IntN(5)/4)
		result := fmt.Appendf(nil, "result %d", i)
		held := tokens[key]
		if held[0] == "" {
			held = [2]string{"0", "0"}
		}
		var got, want string
		switch op := rng.IntN(100); {
		case op < 1:
			s.Close()
			s = openStore(t, dir)
			s.syncFile = noSync
		case op < 40:
			a, err := s.Acquire(ctx, key, fp, lease, lease)
			b, err2 := model.Acquire(ctx, key, fp, lease, lease)
			if a.State == idempotency.Acquired {
				tokens[key] = [2]string{a.Token, b.Token}
			}
			got = fmt.Sprint(a.State, a.Fingerprint, string(a.Result), a.TakenOver, a.Fence, a.Vanished, err)
			want = fmt.Sprint(b.State, b.Fingerprint, string(b.Result), b.TakenOver, b.Fence, b.Vanished, err2)
		case op < 60:
			got = fmt.Sprint(s.Complete(ctx, key, held[0], result, lease))
			want = fmt.Sprint(model.Complete(ctx, key, held[1], result, lease))
		case op < 70:
			got = fmt.Sprint(s.Release(ctx, key, held[0]))
			want = fmt.Sprint(model.Release(ctx, key, held[1]))
		case op < 85:
			l := lease * time.Duration(rng.IntN(2))
			got = fmt.Sprint(s.Extend(ctx, key, held[0], l))
			want = fmt.Sprint(model.Extend(ctx, key, held[1], l))
		default:
			a, err := s.Lookup(ctx, key)
			b, err2 := model.Lookup(ctx, key)
			got = fmt.Sprint(a.State, a.Fingerprint, string(a.Result), a.Fence, err)
			want = fmt.Sprint(b.State, b.Fingerprint, string(b.Result), b.Fence, err2)
			if op < 95 {
				if op < 90 {
					result = nil
				}
				got += fmt.Sprint(s.Resolve(ctx, key, a, result))
				want += fmt.Sprint(model.Resolve(ctx, key, b, result))
			}
		}
		if got != want {
			t.Fatalf("step %d, %s: %s, want %s", i, key, got, want)
		}
	}
}

// All keys and files go in time, but the fences never start over.
func TestOldKeysAreForgotten(t *testing.T) {
	defer setSegmentSize(1 << 10)()
	dir := filepath.Join(t.TempDir(), "keys")
	s := openStore(t, dir)
	s.syncFile = noSync
	keys, files := 0, 0
	for i := range 5000 {
		if _, err := s.Acquire(t.Context(), fmt.Sprint(i), "fp", 0, 0); err != nil {
			t.Fatal(err)
		}
		if i%100 == 0 {
			paths, _ := filepath.Glob(filepath.Join(dir, "*.log"))
			keys, files = max(keys, len(s.records)), max(files, len(paths))
		}
	}
	if keys > 100 || files > 2 {
		t.Errorf("up to %d keys in memory, and %d files", keys, files)
	}
}

func TestFencesOutliveTheirKeys(t *testing.T) {
	defer setSegmentSize(1)() // a file for each block
	dir := filepath.Join(t.TempDir(), "keys")
	var last uint64
	for range 10 {
		s := openStore(t, dir)
		r, err := s.Acquire(t.Context(), "k", "fp", 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if r.Fence <= last {
			t.Fatalf("fence %d after %d", r.Fence, last)
		}
		last = r.Fence
		s.Close()
	}
}

// A duplicate must not hear that a call is done before the disk has it.
func TestDoneWaitsForTheDisk(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "keys"))
	ctx := t.Context()
	r, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	began, end := make(chan struct{}), make(chan struct{})
	s.syncFile = func(*os.File) error { began <- struct{}{}; <-end; return nil }
	completed := make(chan error, 1)
	go func() { completed <- s.Complete(ctx, "k", r.Token, []byte(`{}`), time.Hour) }()
	<-began
	told := make(chan string, 2)
	go func() {
		r, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
		told <- fmt.Sprintf("%v %s %v", r.State, r.Result, err)
	}()
	go func() {
		r, err := s.Lookup(ctx, "k")
		told <- fmt.Sprintf("%v %s %v", r.State, r.Result, err)
	}()
	select {
	case v := <-told:
		t.Errorf("told %s before the sync was over", v)
	case err := <-completed:
		t.Errorf("Complete returned %v before the sync was over", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(end)
	for range 2 {
		if v := <-told; v != "done {} <nil>" {
			t.Errorf("told %s", v)
		}
	}
	if err := <-completed; err != nil {
		t.Error(err)
	}
}

// Nor must anyone hear of a key that a power cut would make free again, or of a free
// one that it would bring back.
func TestLookupWaitsForTheDisk(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "keys"))
	ctx := context.Background()
	r, err := s.Acquire(ctx, "released", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	for key, change := range map[string]func(){
		"taken":    func() { s.Acquire(ctx, "taken", "fp", time.Minute, time.Hour) },
		"released": func() { s.Release(ctx, "released", r.Token) },
	} {
		began, end := make(chan struct{}, 9), make(chan struct{})
		s.syncFile = func(*os.File) error { began <- struct{}{}; <-end; return nil }
		var wg sync.WaitGroup
		wg.Go(change)
		<-began
		told := make(chan idempotency.Record, 1)
		wg.Go(func() { r, _ := s.Lookup(ctx, key); told <- r })
		select {
		case r := <-told:
			t.Errorf("%s: told %v with fence %d before the sync was over", key, r.State, r.Fence)
		case <-time.After(50 * time.Millisecond):
		}
		close(end)
		wg.Wait()
	}
}

func TestOneProcessAtATime(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "keys")
	s := openStore(t, dir)
	if second, err := Open(dir); err == nil {
		second.Close()
		t.Fatal("opened twice")
	}
	s.Close()
	openStore(t, dir)
}

// What a killed process has told anyone is still so for the next one.
func TestKilledProcess(t *testing.T) {
	const env = "FILESTORE_TEST_DIR"
	if dir := os.Getenv(env); dir != "" {
		s := openStore(t, dir)
		var out sync.Mutex
		var wg sync.WaitGroup
		for w := range 8 {
			wg.Go(func() {
				for i := 0; ; i++ {
					key := fmt.Sprint(os.Getpid(), "-", w, "-", i)
					say := func(what string) {
						out.Lock()
						defer out.Unlock()
						fmt.Println("told", key, what)
					}
					r, err := s.Acquire(t.Context(), key, "fp", time.Hour, time.Hour)
					if err != nil {
						t.Error(err)
						return
					}
					say("in-flight")
					if i%3 > 0 {
						say("changing")
						if err := s.Complete(t.Context(), key, r.Token, []byte(key), time.Hour); err != nil {
							t.Error(err)
							return
						}
						say("done")
					}
				}
			})
		}
		wg.Wait()
		return
	}
	defer setSegmentSize(16 << 10)()
	dir := filepath.Join(t.TempDir(), "keys")
	told := map[string]fact{}
	for round := range 5 {
		cmd := exec.Command(os.Args[0], "-test.run", "^TestKilledProcess$")
		cmd.Env = append(os.Environ(), env+"="+dir)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		lines := 0
		for sc := bufio.NewScanner(out); sc.Scan(); {
			w := strings.Fields(sc.Text())
			if len(w) != 3 || w[0] != "told" {
				continue
			}
			if lines++; lines == 1 {
				time.AfterFunc(time.Duration(20+30*round)*time.Millisecond, func() { cmd.Process.Kill() })
			}
			switch w[2] {
			case "in-flight":
				told[w[1]] = fact{state: idempotency.InFlight}
			case "done":
				told[w[1]] = fact{state: idempotency.Done, result: w[1]}
			default:
				delete(told, w[1])
			}
		}
		cmd.Wait()
		if lines == 0 {
			t.Error("killed before it did anything")
		}
		s, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		check(t, s, told)
		s.Close()
	}
	t.Logf("%d facts", len(told))
}

// A call that is told it did not get the key, as the store is closing, must not leave
// it taken.
func TestCloseDuringCalls(t *testing.T) {
	refused := 0
	for round := range 40 {
		dir := filepath.Join(t.TempDir(), "keys")
		s := openStore(t, dir)
		var wg sync.WaitGroup
		failed := make([]string, 32)
		for w := range failed {
			wg.Go(func() {
				for i := 0; failed[w] == ""; i++ {
					key := fmt.Sprint(w, "-", i)
					if _, err := s.Acquire(t.Context(), key, "fp", time.Minute, time.Hour); err != nil {
						failed[w] = key
					}
				}
			})
		}
		time.Sleep(time.Duration(round) * 500 * time.Microsecond)
		s.Close()
		wg.Wait()
		s = openStore(t, dir)
		for _, key := range failed {
			refused++
			if r, err := s.Lookup(t.Context(), key); err != nil || r.State != idempotency.Free {
				t.Errorf("%s: %v (%v)", key, r.State, err)
			}
		}
		s.Close()
	}
	t.Logf("%d calls refused", refused)
}

// A caller whose change is on disk is told so, even if the store is closed before the
// caller looks.
func TestCloseWhileWaiting(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "keys"))
	began, end := make(chan struct{}), make(chan struct{})
	first := true
	s.syncFile = func(*os.File) error {
		if first {
			first = false
			close(began)
			<-end
		}
		return nil
	}
	ctx := context.Background()
	var wg sync.WaitGroup
	wg.Go(func() {
		if _, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour); err != nil {
			t.Error(err)
		}
	})
	<-began
	wg.Go(func() { s.Close() })
	time.Sleep(100 * time.Millisecond)
	wg.Go(func() { // waits for the same change, behind Close
		if r, err := s.Lookup(ctx, "k"); err != nil || r.State != idempotency.InFlight {
			t.Errorf("%v (%v)", r.State, err)
		}
	})
	time.Sleep(100 * time.Millisecond)
	close(end)
	wg.Wait()
}

func TestClosedStoreFails(t *testing.T) {
	s := openStore(t, filepath.Join(t.TempDir(), "keys"))
	r, err := s.Acquire(t.Context(), "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if _, err := s.Acquire(t.Context(), "new", "fp", time.Minute, time.Hour); err == nil {
		t.Error("Acquire succeeded")
	}
	if err := s.Complete(t.Context(), "k", r.Token, nil, time.Hour); err == nil {
		t.Error("Complete succeeded")
	}
}

func BenchmarkStore(b *testing.B) {
	s := openStore(b, filepath.Join(b.TempDir(), "keys"))
	i := 0
	for b.Loop() {
		i++
		call(b, s, fmt.Sprint("k", i))
	}
}

func BenchmarkStoreParallel(b *testing.B) {
	s := openStore(b, filepath.Join(b.TempDir(), "keys"))
	var n atomic.Int64
	b.SetParallelism(2)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			call(b, s, fmt.Sprint("k", n.Add(1)))
		}
	})
}

func call(b *testing.B, s *Store, key string) {
	r, err := s.Acquire(b.Context(), key, "fp", time.Minute, time.Hour)
	if err == nil {
		err = s.Complete(b.Context(), key, r.Token, []byte(`{}`), time.Hour)
	}
	if err != nil {
		b.Error(err)
	}
}
