package storage

import (
	"dynamo/core"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
)

const headerSize = 8 // [ length uint32 ][ CRC uint32 ]

var ErrCrashed = errors.New("storage: crashed at failpoint")

// Log is the Sprint 2 storage: an append-only log of (key, Object) records,
// replayed on open to rebuild the in-memory index.
type Log struct {
	node  core.NodeID
	fp    core.Failpoints
	file  File
	index Mem
}

type record struct {
	Key     string      `json:"k"`
	Obj     core.Object `json:"o"`
	Deleted bool        `json:"d,omitempty"`
}

// record format: [ length uint32 ][ CRC uint32 ][ payload: n bytes ]
func encodeRecord(r record) ([]byte, error) {
	payload, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	buf := make([]byte, 8+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[4:8], crc32.ChecksumIEEE(payload))
	copy(buf[8:], payload)
	return buf, nil
}

// decodeRecord parses one record at the start of b. size is the number of
// bytes the record occupies (header + payload). ok is false if b does not
// start with a complete record whose checksum matches and whose payload
// decodes.
func decodeRecord(b []byte) (record, int, bool) {
	// 1. Header incomplete.
	if len(b) < headerSize {
		return record{}, 0, false
	}
	n := binary.BigEndian.Uint32(b[0:4])
	sum := binary.BigEndian.Uint32(b[4:8])

	// 2. Length claims more bytes than remain.
	if uint64(n) > uint64(len(b)-headerSize) {
		return record{}, 0, false
	}
	payload := b[headerSize : headerSize+int(n)]

	// 3. Checksum mismatch.
	if crc32.ChecksumIEEE(payload) != sum {
		return record{}, 0, false
	}

	var r record
	if err := json.Unmarshal(payload, &r); err != nil {
		return record{}, 0, false
	}
	return r, headerSize + int(n), true
}

var _ core.Storage = (*Log)(nil)

// OpenLog replays the log to rebuild the in-memory index, truncating a torn final record.
func OpenLog(file File, node core.NodeID, fp core.Failpoints) (*Log, error) {
	b, err := file.ReadAll()
	if err != nil {
		return nil, err
	}
	index := Mem{data: make(map[string]core.Object)}

	offset := 0
	for offset < len(b) {
		r, size, ok := decodeRecord(b[offset:])
		if !ok {
			// Torn final record from a crash mid-append. Our failure model
			// rules out disk corruption, so any bad record is the tail.
			if err := file.Truncate(int64(offset)); err != nil {
				return nil, err
			}
			break
		}
		if r.Deleted { // ignore tombstone
			index.Delete(r.Key)
		} else if err := index.Put(r.Key, r.Obj); err != nil {
			return nil, err
		}
		offset += size
	}

	return &Log{node: node, fp: fp, file: file, index: index}, nil
}

func (l *Log) Get(key string) (core.Object, bool) {
	return l.index.Get(key)
}

func (l *Log) Keys(prefix string) []string {
	return l.index.Keys(prefix)
}

// Delete appends a tombstone.
func (l *Log) Delete(key string) error {
	if _, ok := l.index.Get(key); !ok {
		return nil
	}
	if err := l.append(record{Key: key, Deleted: true}); err != nil {
		return err
	}
	return l.index.Delete(key)
}

func (l *Log) Put(key string, obj core.Object) error {
	if err := l.append(record{Key: key, Obj: obj}); err != nil {
		return err
	}
	return l.index.Put(key, obj)
}

// append writes one record and syncs it. The in-memory index is the caller's
// job, and only after append returns nil.
func (l *Log) append(r record) error {
	b, err := encodeRecord(r)
	if err != nil {
		return err
	}
	// Trigger the failpoint between the write to simulate failed when writing the data
	// Write
	half := len(b) / 2
	if err := l.file.Write(b[:half]); err != nil {
		return err
	}
	if l.fp.Hit(l.node, core.FPStorageMidRecord) {
		return fmt.Errorf("%w: %s", ErrCrashed, core.FPStorageMidRecord)
	}
	if err := l.file.Write(b[half:]); err != nil {
		return err
	}
	// Sync
	if l.fp.Hit(l.node, core.FPStorageBeforeFsync) {
		return fmt.Errorf("%w: %s", ErrCrashed, core.FPStorageBeforeFsync)
	}
	return l.file.Sync()
}
