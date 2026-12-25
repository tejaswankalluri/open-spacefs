package ingest

// IsBookkeeping reports whether a record of this type (wal.Header.Type) says something
// about the write log itself and is no part of a change. Such records are always there,
// also when everything is uploaded. A type that this build does not know may be a change.
func IsBookkeeping(typ uint16) bool { return typ == recStream || typ == recDone }
