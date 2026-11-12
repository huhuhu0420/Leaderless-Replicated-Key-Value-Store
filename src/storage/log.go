package storage

import "dynamo/core"

// Log is the Sprint 2 storage: an append-only log of (key, Object) records,
// replayed on open to rebuild the in-memory index.
//
// To decide before implementing:
//   - record framing (length + checksum), so that replay can detect and drop
//     an incomplete final record;
//   - the simulated disk: writes that were not fsynced must be lost on crash,
//     which is what FPStorageBeforeFsync and FPStorageMidRecord exercise.
type Log struct {
	node core.NodeID
	fp   core.Failpoints
	// TODO: file handle, in-memory index
}

var _ core.Storage = (*Log)(nil)

// OpenLog replays the log at path, truncating a torn final record.
func OpenLog(path string, node core.NodeID, fp core.Failpoints) (*Log, error) {
	panic("TODO (Sprint 2)")
}

func (l *Log) Get(key string) (core.Object, bool) {
	panic("TODO (Sprint 2)")
}

func (l *Log) Put(key string, obj core.Object) error {
	panic("TODO (Sprint 2)")
}
