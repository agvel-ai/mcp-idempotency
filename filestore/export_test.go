//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package filestore

import "os"

// SetSync replaces what syncs a file. Call it before using s.
func (s *Store) SetSync(sync func(*os.File) error) { s.syncFile = sync }

// Len returns the number of keys in memory.
func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.records)
}

// SetSegmentSize sets the size of new segments until reset is called.
func SetSegmentSize(n int64) (reset func()) {
	old := segmentSize
	segmentSize = n
	return func() { segmentSize = old }
}
