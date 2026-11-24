package storage

import (
	"fmt"
	"math/rand/v2"
	"slices"
)

// File is the minimal disk the log needs.
// This interface simulate the operation of `file` in package `os`
type File interface {
	Write(p []byte) error
	Sync() error
	ReadAll() ([]byte, error)
	Truncate(size int64) error
}

// syced is the data that stored in the disk
// pending is the data that is still in the memory, it will be stored in the disk when Sync
type MemFile struct {
	synced  []byte
	pending []byte
}

func (m *MemFile) Write(p []byte) error {
	m.pending = append(m.pending, p...)
	return nil
}

func (m *MemFile) Sync() error {
	m.synced = append(m.synced, m.pending...)
	m.pending = nil
	return nil
}

func (m *MemFile) ReadAll() ([]byte, error) {
	out := slices.Concat(m.synced, m.pending)
	return out, nil
}

// Truncate changes the size of the file.
func (m *MemFile) Truncate(size int64) error {
	total := int64(len(m.synced) + len(m.pending))
	if size < 0 || size > total {
		return fmt.Errorf("truncate %d: file has %d bytes", size, total)
	}
	if size <= int64(len(m.synced)) {
		m.synced = m.synced[:size]
		m.pending = m.pending[:0]
	} else {
		m.pending = m.pending[:size-int64(len(m.synced))]
	}
	return nil
}

// Crash simulates power loss: synced data survives, and only a prefix
// of the unsynced data (of a length chosen by rng) reaches the disk.
func (m *MemFile) Crash(rng *rand.Rand) {
	n := len(m.pending)
	size := rng.IntN(n + 1) // 0~n
	m.synced = append(m.synced, m.pending[:size]...)
	m.pending = nil
}
