package sqlitestore

// SetSync replaces what syncs the log at path. Call it before using s.
func (s *Store) SetSync(sync func(path string) error) { s.log.syncFile = sync }
