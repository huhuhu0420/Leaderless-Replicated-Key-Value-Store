package main

import (
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"dynamo/core"
	"dynamo/demo"
)

const (
	ansiReset  = "\x1b[0m"
	ansiBold   = "\x1b[1m"
	ansiDim    = "\x1b[2m"
	ansiRed    = "\x1b[31m"
	ansiGreen  = "\x1b[32m"
	ansiYellow = "\x1b[33m"
	ansiCyan   = "\x1b[36m"
)

func (w *world) paint(s, codes string) string {
	if !w.color || s == "" {
		return s
	}
	return codes + s + ansiReset
}

// show prints one row per node: whether it is up, its copy of every cart
// (each sibling as its own item list), and the hints it holds for other
// replicas. Cells that changed since the last show are highlighted. It reads
// storage directly, bypassing the network, so it shows a crashed node too.
func (w *world) show() {
	if len(w.groups) == 0 {
		fmt.Fprintf(w.out, "  network: connected\n")
	} else {
		parts := make([]string, len(w.groups))
		for i, g := range w.groups {
			parts[i] = "[" + strings.Join(ids(g), " ") + "]"
		}
		fmt.Fprintf(w.out, "  network: %s\n", w.paint("partitioned "+strings.Join(parts, " | "), ansiYellow))
	}

	header := []string{"node", "status"}
	for _, u := range w.users {
		header = append(header, demo.Key(u))
	}
	header = append(header, "hints held for others")

	var rows [][]string
	for _, id := range w.c.Cfg.Nodes {
		status := "up"
		if !w.c.Up(id) {
			status = "DOWN"
		}
		name := string(id)
		if len(w.users) > 0 && slices.Contains(w.c.Replicas(demo.Key(w.users[0])), id) {
			name += " *"
		}
		row := []string{name, status}
		for _, u := range w.users {
			obj, _ := w.c.Stored(id, demo.Key(u))
			row = append(row, siblings(obj))
		}
		row = append(row, w.hints(id))
		rows = append(rows, row)
	}

	width := make([]int, len(header))
	for i, h := range header {
		width[i] = utf8.RuneCountInString(h)
	}
	for _, r := range rows {
		for i, cell := range r {
			width[i] = max(width[i], utf8.RuneCountInString(cell))
		}
	}

	pad := func(s string, n int) string { return s + strings.Repeat(" ", n-utf8.RuneCountInString(s)) }
	var b strings.Builder
	b.WriteString("  ")
	for i, h := range header {
		b.WriteString(w.paint(pad(h, width[i]), ansiBold) + "  ")
	}
	fmt.Fprintln(w.out, strings.TrimRight(b.String(), " "))

	seen := map[string]string{}
	for _, r := range rows {
		b.Reset()
		b.WriteString("  ")
		for i, cell := range r {
			key := r[0] + "|" + header[i]
			seen[key] = cell
			text := pad(cell, width[i])
			switch {
			case i == 1 && cell == "DOWN":
				text = w.paint(text, ansiRed+ansiBold)
			case i > 1 && w.changed(key, cell):
				text = w.paint(text, ansiYellow)
			}
			b.WriteString(text + "  ")
		}
		fmt.Fprintln(w.out, strings.TrimRight(b.String(), " "))
	}
	if len(w.users) > 0 {
		fmt.Fprintf(w.out, "  %s\n", w.paint(fmt.Sprintf("* replica of %s   changed since the last show: highlighted", demo.Key(w.users[0])), ansiDim))
	}
	w.prev = seen
}

// changed reports whether cell differs from what the last show printed at
// the same place. Nothing is highlighted on the first show.
func (w *world) changed(key, cell string) bool {
	old, ok := w.prev[key]
	return ok && old != cell
}

// siblings renders an object as its versions, "[a b] | [a c]", or "-".
func siblings(obj core.Object) string {
	if len(obj.Siblings) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(obj.Siblings))
	for _, s := range obj.Siblings {
		c, err := demo.Decode(s.Value)
		if err != nil {
			parts = append(parts, "?")
			continue
		}
		parts = append(parts, items(c))
	}
	return strings.Join(parts, " | ")
}

// hints renders the hints id keeps as a stand-in, e.g. "for n1: [bread milk]".
// The hint key is "<replica>/<key>"; the cart name is shown only when there
// is more than one cart.
func (w *world) hints(id core.NodeID) string {
	hs := w.c.Hints(id)
	if len(hs) == 0 {
		return "-"
	}
	var parts []string
	for _, k := range sortedKeys(hs) {
		replica, key, _ := strings.Cut(k, "/")
		label := "for " + replica
		if len(w.users) > 1 {
			label += " " + key
		}
		parts = append(parts, label+": "+siblings(hs[k]))
	}
	return strings.Join(parts, ", ")
}

func sortedKeys(m map[string]core.Object) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func ids(g []core.NodeID) []string {
	out := make([]string, len(g))
	for i, id := range g {
		out[i] = string(id)
	}
	return out
}
