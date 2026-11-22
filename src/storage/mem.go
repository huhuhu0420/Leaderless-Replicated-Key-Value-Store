// Package storage holds the implementations of core.Storage.
package storage

import (
	"dynamo/core"
	"slices"
	"strings"
)

// Mem keeps everything in a map and treats it as durable. It is the Sprint 1
// storage: enough for normal-case operation and network-fault tests, where a
// "crash" loses the Node object but not the Mem. Get and Put both Clone, as
// the core.Storage contract requires.
type Mem struct {
	data map[string]core.Object
}

var _ core.Storage = (*Mem)(nil)

func NewMem() *Mem {
	return &Mem{
		data: map[string]core.Object{},
	}
}

func (m *Mem) Get(key string) (core.Object, bool) {
	o, ok := m.data[key]
	return o.Clone(), ok
}

func (m *Mem) Put(key string, obj core.Object) error {
	m.data[key] = obj.Clone()
	return nil
}

func (m *Mem) Keys(prefix string) []string {
	out := []string{}
	for key := range m.data {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	slices.Sort(out)
	return out
}
func (m *Mem) Delete(key string) error {
	delete(m.data, key)
	return nil
}
