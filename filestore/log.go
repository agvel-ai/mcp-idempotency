//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package filestore

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// The log is a row of files, the segments. Each begins with a header:
//
//	8 bytes  magic
//	8 bytes  salt, random
//	8 bytes  number of its first block, XOR salt
//	4 bytes  CRC-32C of the above
//
// Then come blocks, each written and synced at once, before the next is written:
//
//	4 bytes  CRC-32C of the rest of the block
//	4 bytes  length of the entries
//	8 bytes  number of the block, without gaps from one segment to the next, XOR salt
//	8 bytes  the last fence given out
//	entries
//
// An entry holds all there is to know about a key, so it replaces any earlier one:
//
//	1 byte   entryDelete, entryHeld or entryDone
//	key
//	fingerprint, fence, until, forget, and the result if done; not if deleted
//
// Integers are little-endian or, in entries, varints. Strings have their length
// before them.
//
// Nothing is ever changed in place or copied. The oldest segment is deleted once
// the time of every key in it is up. Only the oldest one, since what it says about
// a key may have been replaced or deleted by a later one.
const (
	magic       = "mcpidem1"
	fileHeader  = 28
	blockHeader = 24

	entryDelete = 0
	entryHeld   = 1
	entryDone   = 2
)

// segmentSize is the size past which a new segment is begun.
var segmentSize int64 = 64 << 20

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

type segment struct {
	path   string
	salt   uint64
	first  uint64   // number of its first block
	f      *os.File // nil until that is written
	forget int64    // when the last of its keys may be forgotten
}

func (s *Store) segment(n, first uint64) *segment {
	var salt [8]byte
	rand.Read(salt[:])
	return &segment{path: filepath.Join(s.dir, fmt.Sprintf("%016d.log", n)), salt: binary.LittleEndian.Uint64(salt[:]), first: first}
}

func (g *segment) header() []byte {
	b := binary.LittleEndian.AppendUint64([]byte(magic), g.salt)
	b = binary.LittleEndian.AppendUint64(b, g.first^g.salt)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}

func (g *segment) number() uint64 {
	n, _ := strconv.ParseUint(strings.TrimSuffix(filepath.Base(g.path), ".log"), 10, 64)
	return n
}

// put adds an entry for key to the next block, whose number it returns. The caller
// holds s.mu.
func (s *Store) put(key string, r *record, result []byte) uint64 {
	seg := s.segs[len(s.segs)-1]
	kind := byte(entryHeld)
	if r.done {
		kind = entryDone
	}
	b := appendString(append(s.block, kind), key)
	b = appendString(b, r.fingerprint)
	b = binary.AppendUvarint(b, r.fence)
	b = binary.AppendVarint(b, r.until)
	b = binary.AppendVarint(b, r.forget)
	if r.done {
		b = appendString(b, result)
		r.seg, r.off, r.size, r.sum = seg, s.at+int64(len(b)-len(result)), len(result), crc32.Checksum(result, castagnoli)
	}
	s.block = b
	r.block = s.seq
	seg.forget = max(seg.forget, r.forget)
	return s.seq
}

// erase does the same with an entry that key is free.
func (s *Store) erase(key string) uint64 {
	s.block = appendString(append(s.block, entryDelete), key)
	return s.seq
}

func appendString[T string | []byte](b []byte, v T) []byte {
	return append(binary.AppendUvarint(b, uint64(len(v))), v...)
}

// flush writes the next block and syncs it. Only onesync calls it, one at a time.
func (s *Store) flush() error {
	s.mu.Lock()
	b, seq, at, seg := s.block, s.seq, s.at, s.segs[len(s.segs)-1]
	if len(b) == blockHeader {
		s.mu.Unlock()
		return nil
	}
	fence := s.fence
	s.begin(s.spare, seq+1, at+int64(len(b)))
	if s.at >= segmentSize {
		s.segs = append(s.segs, s.segment(seg.number()+1, seq+1))
		s.at = fileHeader
	}
	s.mu.Unlock()

	if seg.f == nil {
		if err := s.create(seg); err != nil {
			return err
		}
	}
	if len(b)-blockHeader > math.MaxUint32 {
		return errors.New("too much to write at once")
	}
	binary.LittleEndian.PutUint32(b[4:], uint32(len(b)-blockHeader))
	binary.LittleEndian.PutUint64(b[8:], seq^seg.salt)
	binary.LittleEndian.PutUint64(b[16:], fence)
	binary.LittleEndian.PutUint32(b, crc32.Checksum(b[4:], castagnoli))
	if _, err := seg.f.WriteAt(b, at); err != nil {
		return err
	}
	if err := s.syncFile(seg.f); err != nil {
		return err
	}
	s.synced.Store(seq)
	s.spare = b
	if cap(b) > 1<<20 {
		s.spare = nil
	}
	return s.deleteOld(time.Now())
}

// begin starts a block in buf. The caller holds s.mu.
func (s *Store) begin(buf []byte, seq uint64, at int64) {
	s.block = append(buf[:0], make([]byte, blockHeader)...)
	s.seq, s.at = seq, at
}

// create makes the file of a segment. Its header is synced before a block follows,
// so a file that is longer than a header has a good one.
func (s *Store) create(g *segment) (err error) {
	if g.f, err = os.OpenFile(g.path, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600); err != nil {
		return err
	}
	if _, err := g.f.Write(g.header()); err != nil {
		return err
	}
	return errors.Join(s.syncFile(g.f), s.syncDir(s.dir))
}

// syncDir makes last which files there are in dir.
func (s *Store) syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return s.syncFile(d)
}

// deleteOld deletes the oldest segments while no key in them is needed. Each
// deletion is synced before the next, so no gap can show after a power cut. There
// has to be a later one with a block in it, which has the last fence.
func (s *Store) deleteOld(now time.Time) error {
	for {
		s.mu.Lock()
		old := s.segs[0]
		if len(s.segs) == 1 || s.segs[1].f == nil || now.UnixMicro() < old.forget {
			s.mu.Unlock()
			return nil
		}
		s.mu.Unlock()
		if err := os.Remove(old.path); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil // the next flush tries again
		}
		if err := s.syncDir(s.dir); err != nil {
			return err
		}
		s.mu.Lock()
		s.segs = s.segs[1:]
		s.mu.Unlock()
		old.f.Close()
	}
}

// open locks the directory and reads the log. The last process may have been killed
// before it had synced what is found here, so open does that first.
func (s *Store) open() error {
	err := os.Mkdir(s.dir, 0o700)
	made := err == nil
	if !made && !errors.Is(err, fs.ErrExist) {
		return err
	}
	if err := s.takeLock(); err != nil {
		return err
	}
	paths, err := filepath.Glob(filepath.Join(escape(s.dir), "*.log"))
	if err != nil {
		return err
	}
	slices.Sort(paths)
	if len(paths) > 0 {
		err = s.syncDir(s.dir) // files may have been deleted
	} else if err = s.syncDir(filepath.Dir(s.dir)); !made && errors.Is(err, fs.ErrPermission) {
		err = nil // whoever made the directory for us has rights that we do not have
	}
	if err != nil {
		return err
	}
	at := int64(fileHeader)
	for i, path := range paths {
		g := &segment{path: path}
		if i > 0 && g.number() != s.segs[i-1].number()+1 {
			return fmt.Errorf("a file is missing before %s", path)
		}
		s.segs = append(s.segs, g)
		if at, err = s.read(g, i == len(paths)-1); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
	}
	if len(s.segs) == 0 {
		s.segs = []*segment{s.segment(1, 1)}
	}
	s.synced.Store(s.seq)
	s.begin(nil, s.seq+1, at)
	now := time.Now()
	for key, r := range s.records {
		if now.UnixMicro() >= r.forget {
			delete(s.records, key)
		}
	}
	return s.deleteOld(now)
}

// takeLock fails if any process has the store open. Closing s.lock frees it.
func (s *Store) takeLock() (err error) {
	if s.lock, err = os.OpenFile(filepath.Join(s.dir, "lock"), os.O_CREATE|os.O_RDWR, 0o600); err != nil {
		return err
	}
	err = syscall.Flock(int(s.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return errors.New("it is open already, maybe in another process")
	}
	return err
}

// escape makes Glob take dir as it is.
func escape(dir string) string {
	return strings.NewReplacer(`\`, `\\`, `*`, `\*`, `?`, `\?`, `[`, `\[`).Replace(dir)
}

var errDamaged = errors.New("the file is damaged")

// read applies the blocks in a segment and returns where the next one goes.
//
// Only the last block can be incomplete, because each was synced before the next was
// written, and nobody was told of what it says. Anything else that is wrong means that
// keys are lost, and with them the knowledge of what has run.
func (s *Store) read(g *segment, last bool) (at int64, err error) {
	b, err := os.ReadFile(g.path)
	if err != nil {
		return 0, err
	}
	empty := func() (int64, error) {
		*g = *s.segment(g.number(), s.seq+1)
		return fileHeader, nil
	}
	if len(b) <= fileHeader && last {
		return empty() // the header was synced only before the first block
	}
	if len(b) <= fileHeader || string(b[:len(magic)]) != magic {
		return 0, errDamaged
	}
	g.salt = binary.LittleEndian.Uint64(b[8:])
	g.first = binary.LittleEndian.Uint64(b[16:]) ^ g.salt
	if string(b[:fileHeader]) != string(g.header()) || s.seq != 0 && g.first != s.seq+1 {
		return 0, errDamaged
	}
	s.seq = g.first - 1
	at = fileHeader
	start := at // of the last block
	for at < int64(len(b)) {
		entries, ok := readBlock(b[at:], g.salt, s.seq+1, s.seq+1)
		if !ok {
			break
		}
		s.seq++
		s.fence = binary.LittleEndian.Uint64(b[at+16:])
		start = at
		at += blockHeader
		if err := s.apply(g, entries, at); err != nil {
			return 0, err
		}
		at += int64(len(entries))
	}
	rest := b[at:]
	if len(rest) > 0 && !last {
		return 0, errDamaged
	}
	for i := range rest {
		if _, ok := readBlock(rest[i:], g.salt, s.seq+1, s.seq+uint64(len(rest))); ok {
			return 0, errDamaged
		}
	}
	if at == fileHeader {
		return empty()
	}
	if g.f, err = os.OpenFile(g.path, os.O_RDWR, 0); err != nil {
		return 0, err
	}
	if !last {
		return at, nil
	}
	if len(rest) > 0 {
		// Once another segment follows, it would look like damage.
		if err := g.f.Truncate(at); err != nil {
			return 0, err
		}
	}
	// The last block may not have been synced. If that was tried and failed, some
	// systems take it for written all the same, unless it is written again.
	if _, err := g.f.WriteAt(b[start:at], start); err != nil {
		return 0, err
	}
	return at, s.syncFile(g.f)
}

// readBlock returns the entries of the block that b begins with, if its number is
// from lo to hi. Numbers are salted, so nothing a client sent can pass for a block.
func readBlock(b []byte, salt, lo, hi uint64) (entries []byte, ok bool) {
	if len(b) < blockHeader {
		return nil, false
	}
	size := int64(binary.LittleEndian.Uint32(b[4:]))
	seq := binary.LittleEndian.Uint64(b[8:]) ^ salt
	if seq < lo || seq > hi || size > int64(len(b)-blockHeader) {
		return nil, false
	}
	b = b[:blockHeader+size]
	if binary.LittleEndian.Uint32(b) != crc32.Checksum(b[4:], castagnoli) {
		return nil, false
	}
	return b[blockHeader:], true
}

// apply makes the changes in a block whose entries are at off in the segment.
func (s *Store) apply(g *segment, entries []byte, off int64) error {
	d := decoder{b: entries}
	for len(d.b) > 0 && !d.bad {
		kind := d.b[0]
		d.b = d.b[1:]
		key := string(d.string())
		if kind == entryDelete {
			delete(s.records, key)
			continue
		}
		r := &record{fingerprint: string(d.string()), fence: d.uvarint(), until: d.varint(), forget: d.varint()}
		switch kind {
		case entryHeld:
		case entryDone:
			result := d.string()
			r.done = true
			r.seg, r.size, r.sum = g, len(result), crc32.Checksum(result, castagnoli)
			r.off = off + int64(len(entries)-len(d.b)-len(result))
		default:
			d.bad = true
		}
		s.records[key] = r
		g.forget = max(g.forget, r.forget)
	}
	if d.bad {
		return errDamaged
	}
	return nil
}

// decoder reads the parts of an entry. It is bad once one was missing.
type decoder struct {
	b   []byte
	bad bool
}

func (d *decoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.b)
	d.skip(n)
	return v
}

func (d *decoder) varint() int64 {
	v, n := binary.Varint(d.b)
	d.skip(n)
	return v
}

func (d *decoder) skip(n int) {
	if n <= 0 {
		d.b, d.bad = nil, true
		return
	}
	d.b = d.b[n:]
}

func (d *decoder) string() []byte {
	n := d.uvarint()
	if n > uint64(len(d.b)) {
		d.b, d.bad = nil, true
		return nil
	}
	v := d.b[:n]
	d.b = d.b[n:]
	return v
}

// closeFiles also lets others open the store.
func (s *Store) closeFiles() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, g := range s.segs {
		if g.f != nil {
			g.f.Close()
		}
	}
	if s.lock != nil {
		s.lock.Close()
	}
}
