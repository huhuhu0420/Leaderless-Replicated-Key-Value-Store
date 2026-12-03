package node

import (
	"encoding/binary"
	"fmt"

	"dynamo/core"
)

// epochKey is where Deps.Meta keeps the last epoch this node started with.
const epochKey = "epoch"

// nextEpoch reads the epoch of the previous incarnation from meta, and
// durably stores and returns the next one.
func nextEpoch(meta core.Storage) (uint64, error) {
	var last uint64
	if obj, ok := meta.Get(epochKey); ok {
		if len(obj.Siblings) != 1 || len(obj.Siblings[0].Value) != 8 {
			return 0, fmt.Errorf("stored epoch is malformed: %+v", obj)
		}
		last = binary.BigEndian.Uint64(obj.Siblings[0].Value)
	}
	next := last + 1
	value := binary.BigEndian.AppendUint64(nil, next)
	if err := meta.Put(epochKey, core.Object{Siblings: []core.Sibling{{Value: value}}}); err != nil {
		return 0, fmt.Errorf("persist epoch: %w", err)
	}
	return next, nil
}
