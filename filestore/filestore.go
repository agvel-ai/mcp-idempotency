//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

// Package filestore is an [idempotency.Store] in plain files, for a server that is
// a single process. Keys survive a crash or a restart of the server, and it needs
// no database.
//
// Every change goes to the end of a log, and calls that wait for the disk at the
// same moment share one write and one sync. Keys are also kept in memory, without
// their results.
//
// Only one process at a time can open the store, so a new version of a server has
// to wait for the old one to stop. For several processes, or for
// [idempotency.Transactional] tools, there are the sqlitestore and postgresstore
// packages.
package filestore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ashwingopalsamy/mcp-idempotency"
	"github.com/ashwingopalsamy/mcp-idempotency/internal/onesync"
)

// Store is an [idempotency.Store] in a directory. Create one with [Open].
type Store struct {
	dir      string
	lock     *os.File
	disk     onesync.Group // its turn also guards spare
	syncFile func(*os.File) error
	spare    []byte        // for the next block
	synced   atomic.Uint64 // the last block that is on disk

	mu      sync.Mutex // guards what follows, and is never held while waiting for the disk
	records map[string]*record
	fence   uint64     // the last one given out
	segs    []*segment // oldest first
	block   []byte     // what the next sync will write to the last segment
	seq     uint64     // of that block
	at      int64      // where in the segment it will be
}

// record is what the log says about a key. Times are Unix microseconds.
type record struct {
	fingerprint string
	fence       uint64
	until       int64 // lease end while held
	forget      int64 // when the key may be forgotten
	done        bool
	block       uint64 // the block that holds the last change

	// Where the result is, once done.
	seg  *segment
	off  int64
	size int
	sum  uint32 // CRC-32C

	ended chan struct{} // nil until someone waits
}

// token is what the holder of the key shows. No two holds have the same fence.
func (r *record) token() string { return strconv.FormatUint(r.fence, 10) }

func (r *record) state(now time.Time) idempotency.State {
	switch {
	case r.done:
		return idempotency.Done
	case now.UnixMicro() < r.until:
		return idempotency.InFlight
	}
	return idempotency.Lapsed
}

// wake tells those who wait for the key to look again.
func (r *record) wake() {
	if r.ended != nil {
		close(r.ended)
		r.ended = nil
	}
}

var (
	_ idempotency.Store  = (*Store)(nil)
	_ idempotency.Waiter = (*Store)(nil)
)

var errClosed = errors.New("the store is closed")

// Open opens the store in the directory dir, creating it, readable only by its
// owner, if it does not exist. Its parent has to exist. It fails if another process
// has the store open, or if the log is damaged in a way that a crash or a power cut
// cannot explain. Damage to the very last change looks like one of these, so that
// change is dropped.
//
// Every change is synced to disk before a call runs or its result is returned. Once
// writing to the disk has failed, the store refuses every call until it is opened
// again.
func Open(dir string) (*Store, error) { return open(dir, (*os.File).Sync) }

func open(dir string, syncFile func(*os.File) error) (*Store, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, fmt.Errorf("filestore: open %s: %w", dir, err)
	}
	s := &Store{dir: abs, records: map[string]*record{}, syncFile: syncFile}
	s.disk.Sync = s.flush
	if err := s.open(); err != nil {
		s.closeFiles()
		return nil, fmt.Errorf("filestore: open %s: %w", dir, err)
	}
	return s, nil
}

// Close closes the files. Keys stay in them.
func (s *Store) Close() error {
	s.disk.Stop(errClosed, s.closeFiles)
	return nil
}

// find returns the record of key, or nil if there is none or its time is up.
func (s *Store) find(key string, now time.Time) *record {
	r := s.records[key]
	if r != nil && now.UnixMicro() >= r.forget {
		s.drop(key, r)
		return nil
	}
	return r
}

func (s *Store) drop(key string, r *record) {
	delete(s.records, key)
	r.wake()
}

// sweep forgets those of a few keys whose time is up. A range over a map begins
// anywhere, so as each new key looks at four, no more than about a third of the keys
// kept are ones that nobody needs.
func (s *Store) sweep(now time.Time) {
	n := 0
	for key, r := range s.records {
		if now.UnixMicro() >= r.forget {
			s.drop(key, r)
		}
		if n++; n == 4 {
			return
		}
	}
}

// Acquire implements [idempotency.Store].
func (s *Store) Acquire(_ context.Context, key, fingerprint string, lease, keep time.Duration) (idempotency.Record, error) {
	rec, err := s.acquire(key, fingerprint, lease, keep)
	if errors.Is(err, os.ErrClosed) {
		// The time of the key was up before its result could be read.
		rec, err = s.acquire(key, fingerprint, lease, keep)
	}
	return rec, wrap("acquire", err)
}

func (s *Store) acquire(key, fingerprint string, lease, keep time.Duration) (rec idempotency.Record, err error) {
	if err := s.disk.Failed(); err != nil {
		return rec, err
	}
	s.mu.Lock()
	now := time.Now()
	old := s.find(key, now)
	if old != nil {
		state := old.state(now)
		// Only a retry of the same call may take a lapsed key over.
		if state != idempotency.Lapsed || old.fingerprint != fingerprint {
			found := *old
			s.mu.Unlock()
			rec, err := s.report(found, state)
			rec.Fence = 0
			return rec, err
		}
		s.drop(key, old)
	}
	s.sweep(now)
	s.fence++
	end := now.Add(lease)
	r := &record{fingerprint: fingerprint, fence: s.fence, until: end.UnixMicro(), forget: end.Add(keep).UnixMicro()}
	s.records[key] = r
	block := s.put(key, r, nil)
	s.mu.Unlock()
	if err := s.wait(block); err != nil {
		return rec, err
	}
	rec = idempotency.Record{State: idempotency.Acquired, Fingerprint: fingerprint, Token: r.token(), Fence: r.fence, Now: now}
	if old != nil {
		rec.TakenOver, rec.Vanished = true, old.fence
	}
	return rec, nil
}

// report returns what r, a copy of a record, says about a key, once it is sure to
// last: whoever changed it may still be waiting for the disk. The caller must not
// hold s.mu.
func (s *Store) report(r record, state idempotency.State) (idempotency.Record, error) {
	if err := s.wait(r.block); err != nil {
		return idempotency.Record{}, err
	}
	rec := idempotency.Record{State: state, Fingerprint: r.fingerprint, Fence: r.fence}
	if state != idempotency.Done {
		return rec, nil
	}
	rec.Result = make([]byte, r.size)
	// The segment has its file only once the block is on disk.
	if _, err := r.seg.f.ReadAt(rec.Result, r.off); err != nil {
		return idempotency.Record{}, err
	}
	if crc32.Checksum(rec.Result, castagnoli) != r.sum {
		return idempotency.Record{}, errDamaged
	}
	return rec, nil
}

// wait returns once a block is on disk. That may be so although the store has been
// closed, or has failed, since.
func (s *Store) wait(block uint64) error {
	if s.synced.Load() >= block {
		return nil
	}
	if err := s.disk.Wait(); s.synced.Load() < block {
		return err
	}
	return nil
}

// change calls do with the record of key if token holds it, and returns once the
// block that do returns is on disk.
func (s *Store) change(op, key, token string, do func(*record) (block uint64)) error {
	if err := s.disk.Failed(); err != nil {
		return wrap(op, err)
	}
	s.mu.Lock()
	r := s.records[key]
	if r == nil || r.done || r.token() != token {
		s.mu.Unlock()
		return idempotency.ErrNotHolder
	}
	block := do(r)
	s.mu.Unlock() // the wait needs flush, which locks it
	return wrap(op, s.wait(block))
}

// Extend implements [idempotency.Store].
func (s *Store) Extend(_ context.Context, key, token string, lease time.Duration) error {
	return s.change("extend", key, token, func(r *record) uint64 {
		end := time.Now().Add(lease).UnixMicro()
		r.forget += end - r.until
		r.until = end
		if lease <= 0 {
			r.wake() // one of those who wait can take over
		}
		return s.put(key, r, nil)
	})
}

// Complete implements [idempotency.Store].
func (s *Store) Complete(_ context.Context, key, token string, result []byte, ttl time.Duration) error {
	return s.change("complete", key, token, func(r *record) uint64 {
		r.done = true
		r.forget = time.Now().Add(ttl).UnixMicro()
		r.wake()
		return s.put(key, r, result)
	})
}

// Release implements [idempotency.Store].
func (s *Store) Release(_ context.Context, key, token string) error {
	return s.change("release", key, token, func(r *record) uint64 {
		s.drop(key, r)
		return s.erase(key)
	})
}

// Lookup implements [idempotency.Store].
func (s *Store) Lookup(_ context.Context, key string) (idempotency.Record, error) {
	_, _, rec, err := s.lookup(key)
	if errors.Is(err, os.ErrClosed) {
		_, _, rec, err = s.lookup(key) // as in Acquire
	}
	return rec, wrap("lookup", err)
}

// lookup also returns the record itself, and the block of its last change.
func (s *Store) lookup(key string) (r *record, block uint64, rec idempotency.Record, err error) {
	if err := s.disk.Failed(); err != nil {
		return nil, 0, rec, err
	}
	s.mu.Lock()
	now := time.Now()
	if r = s.find(key, now); r == nil {
		// Its release may still be waiting for the disk.
		if block = s.seq; len(s.block) == blockHeader {
			block--
		}
		s.mu.Unlock()
		return nil, 0, idempotency.Record{State: idempotency.Free}, s.wait(block)
	}
	found, state := *r, r.state(now)
	s.mu.Unlock()
	rec, err = s.report(found, state)
	return r, found.block, rec, err
}

// Resolve implements [idempotency.Store].
func (s *Store) Resolve(_ context.Context, key string, old idempotency.Record, result []byte) error {
	r, seen, rec, err := s.lookup(key)
	if err != nil {
		return wrap("resolve", err)
	}
	if rec.State != old.State || rec.Fence != old.Fence || !bytes.Equal(rec.Result, old.Result) ||
		rec.State != idempotency.Done && rec.State != idempotency.Lapsed {
		return idempotency.ErrNotHolder
	}
	s.mu.Lock()
	// The key may have changed since. A result that has was put in a later block, as
	// this one was on disk before it was read.
	if now := time.Now(); s.find(key, now) != r || r.state(now) != rec.State || r.done && r.block != seen {
		s.mu.Unlock()
		return idempotency.ErrNotHolder
	}
	var block uint64
	if result == nil {
		s.drop(key, r)
		block = s.erase(key)
	} else {
		r.done = true
		block = s.put(key, r, result)
		r.wake()
	}
	s.mu.Unlock()
	return wrap("resolve", s.wait(block))
}

// Wait implements [idempotency.Waiter].
func (s *Store) Wait(key string) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.records[key]
	if r == nil || r.done {
		return nil
	}
	if r.ended == nil {
		r.ended = make(chan struct{})
	}
	return r.ended
}

func wrap(op string, err error) error {
	if err == nil || errors.Is(err, idempotency.ErrNotHolder) {
		return err
	}
	return fmt.Errorf("filestore: %s: %w", op, err)
}
