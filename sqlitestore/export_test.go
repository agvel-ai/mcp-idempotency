package sqlitestore

// SetSync replaces what syncs the log at path. Call it before using s.
func (s *Store) SetSync(syncLog func(path string) error) { s.log.syncFile = syncLog }

// SyncLog returns what syncs a log, and sets synced to what reads the file that
// it last synced.
func SyncLog(synced *func() string) (syncLog func(path string) error) {
	l := new(logFile)
	*synced = func() string {
		b := make([]byte, 100)
		n, _ := l.f.ReadAt(b, 0)
		return string(b[:n])
	}
	return l.sync
}
