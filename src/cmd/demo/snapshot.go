package main

import (
	"fmt"
	"slices"
	"strings"

	"dynamo/core"
	"dynamo/demo"
)

// Snapshot is the whole visible state after one step of the demo. The
// terminal table (show) and the web replay (-html) are both drawn from it.
type Snapshot struct {
	Scene      int        `json:"scene"`
	SceneTitle string     `json:"sceneTitle"`
	Command    string     `json:"command,omitempty"`   // as run, after $r0 substitution
	OK         *bool      `json:"ok,omitempty"`        // outcome of add/read/write, if any
	Result     string     `json:"result,omitempty"`    // its message
	Narration  []string   `json:"narration,omitempty"` // say lines of this step
	Event      string     `json:"event,omitempty"`     // e.g. a failpoint that crashed a node
	Time       string     `json:"time"`                // virtual time
	Groups     [][]string `json:"groups,omitempty"`    // partition, nil when connected
	Devices    []string   `json:"devices"`
	Nodes      []NodeView `json:"nodes"`
}

// NodeView is one node: whether it runs, whether it is a replica of the
// first cart, its copy of every cart, and the hints it holds for others.
type NodeView struct {
	ID      string               `json:"id"`
	Up      bool                 `json:"up"`
	Armed   string               `json:"armed,omitempty"` // failpoint it will crash at
	Replica bool                 `json:"replica"`
	Carts   map[string][]Version `json:"carts"` // cart key -> its siblings
	Hints   []HintView           `json:"hints,omitempty"`
}

// HintView is a write a node keeps as a stand-in for replica For.
type HintView struct {
	For      string    `json:"for"`
	Cart     string    `json:"cart"`
	Versions []Version `json:"versions"`
}

// Version is one sibling: the dot the coordinator gave it, e.g. "(n5,3)",
// and its items.
type Version struct {
	Dot   string   `json:"dot"`
	Items []string `json:"items"`
}

// snapshot reads every node's storage directly, bypassing the network, so a
// crashed node is shown too.
func (w *world) snapshot() Snapshot {
	s := Snapshot{
		Scene:      w.scene,
		SceneTitle: w.title,
		Time:       w.c.Net.Now().String(),
	}
	for _, g := range w.groups {
		s.Groups = append(s.Groups, ids(g))
	}
	for name := range w.devices {
		s.Devices = append(s.Devices, name)
	}
	slices.Sort(s.Devices)

	var reps []core.NodeID
	if len(w.users) > 0 {
		reps = w.c.Replicas(demo.Key(w.users[0]))
	}
	for _, id := range w.c.Cfg.Nodes {
		n := NodeView{
			ID:      string(id),
			Up:      w.c.Up(id),
			Replica: slices.Contains(reps, id),
			Armed:   w.armed[id],
			Carts:   map[string][]Version{},
		}
		for _, u := range w.users {
			obj, _ := w.c.Stored(id, demo.Key(u))
			n.Carts[demo.Key(u)] = versions(obj)
		}
		hs := w.c.Hints(id)
		for _, k := range sortedKeys(hs) {
			replica, key, _ := strings.Cut(k, "/")
			n.Hints = append(n.Hints, HintView{For: replica, Cart: key, Versions: versions(hs[k])})
		}
		s.Nodes = append(s.Nodes, n)
	}
	return s
}

// versions decodes every sibling of obj into its dot and sorted items. A
// value that is not a cart shows as ["?"].
func versions(obj core.Object) []Version {
	out := []Version{}
	for _, sib := range obj.Siblings {
		v := Version{Dot: dotText(sib.Dot), Items: []string{"?"}}
		if c, err := demo.Decode(sib.Value); err == nil {
			v.Items = c.Items()
		}
		out = append(out, v)
	}
	return out
}

func dotText(d core.Dot) string { return fmt.Sprintf("(%s,%d)", d.Node, d.Counter) }
