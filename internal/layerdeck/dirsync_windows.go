package layerdeck

// syncDirectory is a documented no-op on Windows. The Go standard library
// cannot portably open a directory for Sync there. Envelope contents still
// use file Sync and publication still uses an exclusive hard link.
func syncDirectory(string) error { return nil }
