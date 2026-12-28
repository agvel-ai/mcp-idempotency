//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package filestore

import "os"

// OpenWith is Open with something else to sync files and directories.
func OpenWith(dir string, syncFile func(*os.File) error) (*Store, error) {
	return open(dir, syncFile)
}

// SetSync replaces what syncs a file. Call it before using s.
func (s *Store) SetSync(syncFile func(*os.File) error) { s.syncFile = syncFile }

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
