//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package filestore_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/filestore"
)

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

// facts are what callers were told, and what a call that runs may make of it.
type facts struct {
	mu          sync.Mutex
	told, maybe map[string]fact
	fence       uint64 // the highest that anyone was told of
}

func newFacts() *facts { return &facts{told: map[string]fact{}, maybe: map[string]fact{}} }

func (f *facts) tell(key string, v fact) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.told[key] = v
	f.fence = max(f.fence, v.fence)
	delete(f.maybe, key)
}

func (f *facts) begin(key string, next fact) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.told[key]; !ok {
		f.told[key] = free
	}
	f.maybe[key] = next
}

func (f *facts) all() map[string]fact {
	f.mu.Lock()
	defer f.mu.Unlock()
	return maps.Clone(f.told)
}

// settle checks what s says about each key, and takes it for the truth.
func (f *facts) settle(t *testing.T, s *filestore.Store) error {
	for key, told := range f.told {
		r, err := s.Lookup(t.Context(), key)
		if err != nil {
			return err
		}
		got := fact{r.State, string(r.Result), r.Fence}
		if maybe, ok := f.maybe[key]; !told.is(got) && !(ok && maybe.is(got)) {
			t.Errorf("%s: %.30v, but a caller was told %.30v, and the last call would have made it %.30v (%v)", key, got, told, maybe, ok)
		}
		f.tell(key, got)
	}
	return nil
}

func check(t *testing.T, s *filestore.Store, told map[string]fact) {
	t.Helper()
	for key, f := range told {
		if r, err := s.Lookup(t.Context(), key); err != nil || r.State != f.state || string(r.Result) != f.result {
			t.Errorf("%s: %v %q (%v), but a caller was told %v %q", key, r.State, r.Result, err, f.state, f.result)
		}
	}
}

func noSync(*os.File) error { return nil }

var errKilled = errors.New("killed")

// disk knows what of a store's directory is on disk, and what only the system has.
type disk struct {
	t    *testing.T
	dir  string
	f    *facts
	rng  *rand.Rand
	mu   sync.Mutex
	left int  // syncs until the process is killed
	dead bool // it has been
	busy bool // the store is open, so blocks are new

	synced map[string][]byte // contents
	listed map[string]bool   // names in the directory

	cuts, torn, deleted, kills int
	calls                      atomic.Int64
}

func newDisk(t *testing.T, seed uint64) *disk {
	return &disk{
		t: t, dir: filepath.Join(t.TempDir(), "keys"), f: newFacts(), rng: rand.New(rand.NewPCG(1, seed)),
		synced: map[string][]byte{}, listed: map[string]bool{},
	}
}

func (d *disk) read() map[string][]byte {
	files := map[string][]byte{}
	paths, _ := filepath.Glob(filepath.Join(d.dir, "*.log"))
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			d.t.Error(err)
		}
		files[filepath.Base(p)] = b
	}
	return files
}

func (d *disk) write(files map[string][]byte) (dir string) {
	dir = filepath.Join(d.t.TempDir(), "keys")
	if err := os.Mkdir(dir, 0o700); err != nil {
		d.t.Error(err)
	}
	for name, b := range files {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			d.t.Error(err)
		}
	}
	return dir
}

// sync is what the store calls. No one else writes while it runs. Each time, the power
// is cut in a copy, and sometimes the process is killed instead of the sync.
func (d *disk) sync(file *os.File) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.dead {
		return errKilled
	}
	now := d.read()
	d.cut(now)
	d.cut(now)
	if d.left--; d.left == 0 {
		// What was written stays, but nothing says that it is on disk. The write
		// itself may not have been over.
		name := filepath.Base(file.Name())
		if n := len(d.synced[name]); d.busy && len(now[name]) > n && d.rng.IntN(2) == 0 {
			now[name] = now[name][:n+d.rng.IntN(len(now[name])-n)]
		}
		d.dir, d.dead = d.write(now), true
		d.kills++
		return errKilled
	}
	if info, err := file.Stat(); err != nil {
		d.t.Error(err)
	} else if !info.IsDir() {
		d.synced[filepath.Base(file.Name())] = now[filepath.Base(file.Name())]
	} else if file.Name() == d.dir {
		for name := range d.listed {
			if _, ok := now[name]; !ok {
				d.deleted++
			}
		}
		clear(d.listed)
		for name := range now {
			d.listed[name] = true
		}
	}
	return nil
}

// cut starts a store on what a power cut may leave.
func (d *disk) cut(now map[string][]byte) {
	d.cuts++
	d.f.mu.Lock()
	f := &facts{told: maps.Clone(d.f.told), maybe: maps.Clone(d.f.maybe), fence: d.f.fence}
	d.f.mu.Unlock()
	left := map[string][]byte{}
	names := maps.Clone(d.listed)
	for name := range now {
		names[name] = true
	}
	for name := range names {
		next, exists := now[name]
		if (!exists || !d.listed[name]) && d.rng.IntN(2) == 0 {
			continue // this change of the directory was, or was not, on disk
		}
		old := d.synced[name]
		if !exists || bytes.Equal(old, next) {
			left[name] = old
			continue
		}
		// Of what changed, some sectors, in any order.
		d.torn++
		lo, hi := min(len(old), len(next)), max(len(old), len(next))
		b := make([]byte, lo+d.rng.IntN(hi-lo+1))
		new := d.rng.IntN(4) // mostly old, or mostly new
		for at := 0; at < len(b); at += 512 {
			from := old
			if d.rng.IntN(4) <= new {
				from = next
			}
			if at < len(from) {
				copy(b[at:min(at+512, len(b))], from[at:])
			}
		}
		left[name] = b
	}
	dir := d.write(left)
	// Twice, since the first start repairs the log and writes to it.
	for i := range 2 {
		s, err := filestore.OpenWith(dir, noSync)
		if err != nil {
			d.t.Errorf("after a power cut: %v", err)
			return
		}
		if err := f.settle(d.t, s); err != nil {
			d.t.Error(err)
		}
		key := fmt.Sprint("after ", i)
		r, err := s.Acquire(d.t.Context(), key, "fp", time.Minute, time.Hour)
		if err != nil || r.Fence <= f.fence {
			d.t.Errorf("fence %d after %d (%v)", r.Fence, f.fence, err)
		}
		f.tell(key, fact{state: idempotency.InFlight, fence: r.Fence})
		s.Close()
	}
}

// Whatever a caller has been told must still be so after a power cut, which leaves
// what was synced and any part of what was written since. That includes what a process
// tells which was started after another was killed, and found what that one had written.
func TestPowerCut(t *testing.T) {
	defer filestore.SetSegmentSize(1 << 10)()
	cuts, torn, deleted, kills, calls := 0, 0, 0, 0, int64(0)
	for seed := range uint64(8) {
		d := newDisk(t, seed)
		for round := range 9 {
			d.left, d.dead = 1+d.rng.IntN(30), false
			if d.rng.IntN(4) == 0 {
				d.left = 1 + d.rng.IntN(3) // most likely while it starts
			}
			s, err := filestore.OpenWith(d.dir, d.sync)
			if err == nil {
				d.busy = true
				err = d.work(s, round)
				s.Close()
				d.busy = false
			}
			if err != nil && !d.dead {
				t.Fatalf("round %d: %v", round, err)
			}
			if t.Failed() {
				return
			}
		}
		cuts, torn, deleted, kills, calls = cuts+d.cuts, torn+d.torn, deleted+d.deleted, kills+d.kills, calls+d.calls.Load()
	}
	t.Logf("%d power cuts, %d files with a part of a write, %d files deleted, %d kills, %d calls", cuts, torn, deleted, kills, calls)
	if cuts < 500 || torn < 200 || deleted < 10 || kills < 20 || calls < 200 {
		t.Error("too little was tried")
	}
}

// work makes calls of every kind, at once but each on a key of its own.
func (d *disk) work(s *filestore.Store, round int) error {
	ctx, f := d.t.Context(), d.f
	if err := f.settle(d.t, s); err != nil {
		return err
	}
	const long = 100 * time.Hour
	var wg sync.WaitGroup
	errs := make([]error, 6)
	seed := d.rng.Uint64() // sync uses d.rng once they run
	for w := range errs {
		wg.Go(func() {
			rng := rand.New(rand.NewPCG(seed, uint64(w)))
			tokens := map[string]string{}
			for i := range 12 {
				if round < 4 || rng.IntN(3) == 0 {
					// Keys that nobody needs any more, so that files are deleted.
					r, err := s.Acquire(ctx, fmt.Sprint("short ", round, w, i), "fp", 0, 0)
					if err != nil {
						errs[w] = err
						return
					}
					f.mu.Lock()
					f.fence = max(f.fence, r.Fence)
					f.mu.Unlock()
					continue
				}
				key := fmt.Sprint(w, "-", rng.IntN(3))
				old, ok := f.all()[key]
				if !ok {
					old = free
				}
				next, result := free, strings.Repeat(fmt.Sprint(rng.IntN(1000)), rng.IntN(300))
				done := fact{idempotency.Done, result, old.fence}
				token := tokens[key]
				var err error
				switch op := rng.IntN(4); {
				case old.state == idempotency.Free, old.state == idempotency.Lapsed && op < 2:
					lease := time.Duration(rng.IntN(2)) * long
					next = fact{state: idempotency.InFlight}
					if lease == 0 {
						next.state = idempotency.Lapsed
					}
					f.begin(key, next)
					var r idempotency.Record
					if r, err = s.Acquire(ctx, key, "fp", lease, long); err != nil {
						break
					}
					if r.State != idempotency.Acquired || r.TakenOver != (old.state == idempotency.Lapsed) || r.Vanished != old.fence {
						d.t.Errorf("%s: %+v after %v", key, r, old)
					}
					tokens[key], next.fence = r.Token, r.Fence
				case old.state == idempotency.Done, token == "" && old.state == idempotency.Lapsed:
					var r idempotency.Record
					if r, err = s.Lookup(ctx, key); err != nil {
						break
					}
					if op == 0 {
						f.begin(key, next)
						err = s.Resolve(ctx, key, r, nil)
						break
					}
					next = done
					f.begin(key, next)
					err = s.Resolve(ctx, key, r, []byte(result))
				case token == "":
					continue // held by a process that was killed
				case op == 0:
					next = done
					f.begin(key, next)
					err = s.Complete(ctx, key, token, []byte(result), long)
				case op == 1:
					f.begin(key, next)
					err = s.Release(ctx, key, token)
				default:
					lease := time.Duration(op-2) * long
					next = fact{state: idempotency.InFlight, fence: old.fence}
					if lease == 0 {
						next.state = idempotency.Lapsed
					}
					f.begin(key, next)
					err = s.Extend(ctx, key, token, lease)
				}
				if err != nil {
					errs[w] = err
					return
				}
				f.tell(key, next)
				d.calls.Add(1)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// A process that is killed while it deletes files leaves it to the next one to make
// that last, before that one deletes more. Or the first could come back without the rest.
func TestKilledWhileDeleting(t *testing.T) {
	defer filestore.SetSegmentSize(1)() // a file for each block
	d := newDisk(t, 0)
	s, err := filestore.OpenWith(d.dir, d.sync)
	if err != nil {
		t.Fatal(err)
	}
	for i, lease := range []time.Duration{time.Second, time.Second, time.Hour} {
		if _, err := s.Acquire(t.Context(), fmt.Sprint(i), "fp", lease, 0); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(time.Second)
	s.SetSync(func(f *os.File) error {
		if len(d.read()) < len(d.listed) {
			d.left = 1
		}
		return d.sync(f)
	})
	if _, err := s.Acquire(t.Context(), "last", "fp", time.Hour, 0); err != nil || !d.dead {
		t.Fatalf("not killed (%v)", err)
	}
	s.Close()
	d.dead = false
	s, err = filestore.OpenWith(d.dir, func(f *os.File) error {
		for range 20 {
			d.cut(d.read())
		}
		return d.sync(f)
	})
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if d.deleted < 2 {
		t.Errorf("%d files deleted", d.deleted)
	}
}

// If the process ends right after it made the directory, the next one has to see to
// it that the directory lasts.
func TestNewDirectoryLasts(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "keys")
	if _, err := filestore.OpenWith(dir, func(*os.File) error { return errKilled }); !errors.Is(err, errKilled) {
		t.Fatal(err)
	}
	synced := map[string]bool{}
	s, err := filestore.OpenWith(dir, func(f *os.File) error { synced[f.Name()] = true; return nil })
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if !synced[parent] {
		t.Errorf("synced only %v", synced)
	}
}

// Someone else may have made the directory, in one that the server cannot read.
func TestUnreadableParent(t *testing.T) {
	parent := t.TempDir()
	dir := filepath.Join(parent, "keys")
	if err := errors.Join(os.Mkdir(dir, 0o700), os.Chmod(parent, 0o111)); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(parent, 0o700)
	open(t, dir)
}

// A call that is told it did not get the key, as the store is closing, must not leave
// it taken.
func TestCloseDuringCalls(t *testing.T) {
	refused := 0
	for round := range 40 {
		dir := filepath.Join(t.TempDir(), "keys")
		s := open(t, dir)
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
		s = open(t, dir)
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

// history writes a log of several blocks to a new directory, and returns the facts
// after each.
func history(t *testing.T) (dir string, after []map[string]fact) {
	t.Helper()
	dir = filepath.Join(t.TempDir(), "keys")
	s := open(t, dir)
	f := newFacts()
	for i := range 6 {
		key := fmt.Sprint("k", i)
		r, err := s.Acquire(t.Context(), key, "fp", time.Hour, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		f.tell(key, fact{state: idempotency.InFlight})
		after = append(after, f.all())
		if i%2 == 0 {
			if err := s.Complete(t.Context(), key, r.Token, []byte(key), time.Hour); err != nil {
				t.Fatal(err)
			}
			f.tell(key, fact{state: idempotency.Done, result: key})
			after = append(after, f.all())
		}
	}
	s.Close()
	return dir, after
}

// A log that ends early is one that was being written. One that is damaged before
// its end has lost keys, so it must not be used as if nothing were missing.
func TestDamagedLog(t *testing.T) {
	dir, after := history(t)
	paths, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	log, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	reopen := func(b []byte) (*filestore.Store, error) {
		t.Helper()
		if err := os.WriteFile(paths[0], b, 0o600); err != nil {
			t.Fatal(err)
		}
		return filestore.Open(dir)
	}
	// Each length gives the facts after some block, and never fewer than a shorter one.
	blocks := 0
	for n := 0; n <= len(log); n += 3 {
		s, err := reopen(log[:n])
		if err != nil {
			t.Fatalf("cut to %d bytes: %v", n, err)
		}
		if blocks < len(after) {
			held := 0
			for key, f := range after[blocks] {
				if r, _ := s.Lookup(t.Context(), key); r.State == f.state {
					held++
				}
			}
			if held == len(after[blocks]) {
				blocks++
			}
		}
		if blocks > 0 {
			check(t, s, after[blocks-1])
		}
		s.Close()
	}
	if blocks < len(after)-1 {
		t.Errorf("found the facts after %d blocks of %d", blocks, len(after))
	}
	// Every byte but those of the last block matters.
	last := len(log) - 60
	for i := range log {
		b := bytes.Clone(log)
		b[i] ^= 0x10
		s, err := reopen(b)
		switch {
		case err == nil:
			if i < last {
				t.Errorf("a wrong byte at %d of %d went unnoticed", i, len(log))
			}
			check(t, s, after[len(after)-2])
			s.Close()
		case !strings.Contains(err.Error(), "damaged"):
			t.Errorf("a wrong byte at %d: %v", i, err)
		}
	}
	if s, err := reopen(log); err != nil {
		t.Error(err)
	} else {
		check(t, s, after[len(after)-1])
	}
}

// A log of many files is one log.
func TestSegments(t *testing.T) {
	defer filestore.SetSegmentSize(2 << 10)()
	dir := filepath.Join(t.TempDir(), "keys")
	s := open(t, dir)
	ctx := t.Context()
	files := func() []string {
		paths, _ := filepath.Glob(filepath.Join(dir, "*.log"))
		return paths
	}
	f := newFacts()
	var fence uint64
	fill := func(n int) {
		t.Helper()
		for i := range n {
			key := fmt.Sprint(i, "-", fence)
			r, err := s.Acquire(ctx, key, "fp", time.Minute, 0)
			if err != nil {
				t.Fatal(err)
			}
			if r.Fence <= fence {
				t.Fatalf("fence %d after %d", r.Fence, fence)
			}
			fence = r.Fence
			if err := s.Complete(ctx, key, r.Token, []byte(key), time.Hour); err != nil {
				t.Fatal(err)
			}
			f.tell(key, fact{state: idempotency.Done, result: key})
		}
	}
	fill(60)
	n := len(files())
	if n < 3 {
		t.Fatalf("%d files", n)
	}
	s.Close()
	s = open(t, dir)
	check(t, s, f.all())
	fill(1)
	if len(files()) < n {
		t.Error("a file that is still needed was deleted")
	}
	s.Close()

	// One in the middle is missing.
	gone := files()[1]
	if err := os.Rename(gone, gone+".away"); err != nil {
		t.Fatal(err)
	}
	if s, err := filestore.Open(dir); err == nil {
		s.Close()
		t.Error("nobody noticed that a file is missing")
	}
	if err := os.Rename(gone+".away", gone); err != nil {
		t.Fatal(err)
	}
	s = open(t, dir)
	check(t, s, f.all())
	s.Close()
}

// All keys and files go in time, but the fences never start over.
func TestOldKeysAreForgotten(t *testing.T) {
	defer filestore.SetSegmentSize(1 << 10)()
	dir := filepath.Join(t.TempDir(), "keys")
	s := open(t, dir)
	s.SetSync(noSync)
	keys, files := 0, 0
	for i := range 5000 {
		if _, err := s.Acquire(t.Context(), fmt.Sprint(i), "fp", 0, 0); err != nil {
			t.Fatal(err)
		}
		if i%100 == 0 {
			paths, _ := filepath.Glob(filepath.Join(dir, "*.log"))
			keys, files = max(keys, s.Len()), max(files, len(paths))
		}
	}
	if keys > 100 || files > 2 {
		t.Errorf("up to %d keys in memory, and %d files", keys, files)
	}
}

func TestFencesOutliveTheirKeys(t *testing.T) {
	defer filestore.SetSegmentSize(1)() // a file for each block
	dir := filepath.Join(t.TempDir(), "keys")
	var last uint64
	for range 10 {
		s := open(t, dir)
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

// What an incomplete block leaves must not look like damage once the log goes on in
// another file.
func TestIncompleteBlockIsCutOff(t *testing.T) {
	dir, after := history(t)
	paths, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	log, err := os.OpenFile(paths[0], os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := log.Write(make([]byte, 10<<10)); err != nil {
		t.Fatal(err)
	}
	log.Close()
	defer filestore.SetSegmentSize(1)()
	for i := range 3 {
		s := open(t, dir)
		check(t, s, after[len(after)-1])
		for j := range 2 {
			if _, err := s.Acquire(t.Context(), fmt.Sprint("new", i, j), "fp", time.Hour, time.Hour); err != nil {
				t.Fatal(err)
			}
		}
		s.Close()
	}
}

// A result that changed on disk is no result.
func TestDamagedResult(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "keys")
	s := open(t, dir)
	r, err := s.Acquire(t.Context(), "k", "fp", time.Hour, time.Hour)
	if err == nil {
		err = s.Complete(t.Context(), "k", r.Token, []byte("paid 100"), time.Hour)
	}
	if err != nil {
		t.Fatal(err)
	}
	paths, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	log, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths[0], bytes.Replace(log, []byte("paid 100"), []byte("paid 900"), 1), 0o600); err != nil {
		t.Fatal(err)
	}
	if r, err := s.Lookup(t.Context(), "k"); err == nil {
		t.Errorf("got %s", r.Result)
	}
}

func TestOneProcessAtATime(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "keys")
	s := open(t, dir)
	if second, err := filestore.Open(dir); err == nil {
		second.Close()
		t.Fatal("opened twice")
	}
	s.Close()
	open(t, dir)
}

// After a failed sync the system may have dropped the data, and a later sync
// would not say so.
func TestFailedDiskIsFinal(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "keys")
	s := open(t, dir)
	ctx := t.Context()
	r, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("I/O error")
	fail := true
	s.SetSync(func(*os.File) error {
		if fail {
			return failure
		}
		return nil
	})
	if err := s.Complete(ctx, "k", r.Token, []byte(`{}`), time.Hour); !errors.Is(err, failure) {
		t.Errorf("Complete: %v", err)
	}
	fail = false
	_, acquire := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
	_, lookup := s.Lookup(ctx, "k")
	for name, err := range map[string]error{
		"Acquire": acquire, "Lookup": lookup,
		"Extend":  s.Extend(ctx, "k", r.Token, time.Minute),
		"Release": s.Release(ctx, "k", r.Token),
		"Resolve": s.Resolve(ctx, "k", r, nil),
	} {
		if !errors.Is(err, failure) {
			t.Errorf("%s: %v", name, err)
		}
	}
	s.Close()
	open(t, dir)
}

func TestClosedStoreFails(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys"))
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

// A duplicate must not hear that a call is done before the disk has it.
func TestDoneWaitsForTheDisk(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys"))
	ctx := t.Context()
	r, err := s.Acquire(ctx, "k", "fp", time.Minute, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	began, end := make(chan struct{}), make(chan struct{})
	s.SetSync(func(*os.File) error { began <- struct{}{}; <-end; return nil })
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
	s := open(t, filepath.Join(t.TempDir(), "keys"))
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
		s.SetSync(func(*os.File) error { began <- struct{}{}; <-end; return nil })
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

// A caller whose change is on disk is told so, even if the store is closed before the
// caller looks.
func TestCloseWhileWaiting(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys"))
	began, end := make(chan struct{}), make(chan struct{})
	first := true
	s.SetSync(func(*os.File) error {
		if first {
			first = false
			close(began)
			<-end
		}
		return nil
	})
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

// After a failed sync, some systems hold what they could not write for written. So the
// next process has to write the last block again.
func TestLastBlockIsWrittenAgain(t *testing.T) {
	dir, _ := history(t)
	paths, _ := filepath.Glob(filepath.Join(dir, "*.log"))
	past := time.Now().Add(-time.Hour)
	if err := os.Chtimes(paths[0], past, past); err != nil {
		t.Fatal(err)
	}
	open(t, dir)
	if info, err := os.Stat(paths[0]); err != nil || !info.ModTime().After(past.Add(time.Minute)) {
		t.Errorf("last written %v (%v)", info.ModTime(), err)
	}
}

// While one sync runs, everyone else can write, and one more serves them all.
func TestCallsShareSyncs(t *testing.T) {
	s := open(t, filepath.Join(t.TempDir(), "keys"))
	var syncs atomic.Int64
	s.SetSync(func(*os.File) error { syncs.Add(1); time.Sleep(5 * time.Millisecond); return nil })
	const callers, calls = 16, 10
	var wg sync.WaitGroup
	for w := range callers {
		wg.Go(func() {
			for i := range calls {
				key := fmt.Sprint(w, "-", i)
				r, err := s.Acquire(t.Context(), key, "fp", time.Minute, time.Hour)
				if err == nil {
					err = s.Complete(t.Context(), key, r.Token, []byte(`{}`), time.Hour)
				}
				if err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if n := syncs.Load(); n > 2*callers*calls/3 {
		t.Errorf("%d syncs for %d changes", n, 2*callers*calls)
	}
}

// The store does the same as MemoryStore, whatever the order of calls, and though it
// is closed and opened in between.
func TestLikeMemoryStore(t *testing.T) {
	defer filestore.SetSegmentSize(4 << 10)()
	dir := filepath.Join(t.TempDir(), "keys")
	s := open(t, dir)
	s.SetSync(noSync)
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
			s = open(t, dir)
			s.SetSync(noSync)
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

// What a killed process has told anyone is still so for the next one.
func TestKilledProcess(t *testing.T) {
	const env = "FILESTORE_TEST_DIR"
	if dir := os.Getenv(env); dir != "" {
		s := open(t, dir)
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
	defer filestore.SetSegmentSize(16 << 10)()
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
		s, err := filestore.Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		check(t, s, told)
		s.Close()
	}
	t.Logf("%d facts", len(told))
}
