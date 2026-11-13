// Package storage holds the implementations of core.Storage.
package storage

import "dynamo/core"

// Mem keeps everything in a map and treats it as durable. It is the Sprint 1
// storage: enough for normal-case operation and network-fault tests, where a
// "crash" loses the Node object but not the Mem. Get and Put both Clone, as
// the core.Storage contract requires.
type Mem struct {
	data map[string]core.Object
}

var _ core.Storage = (*Mem)(nil)

func NewMem() *Mem {
	panic("TODO")
}

func (m *Mem) Get(key string) (core.Object, bool) {
	panic("TODO")
}

func (m *Mem) Put(key string, obj core.Object) error {
	panic("TODO")
}
