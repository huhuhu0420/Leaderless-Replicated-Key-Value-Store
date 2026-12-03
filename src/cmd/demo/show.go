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
// replicas. Cells that changed since the last show are highlighted.
func (w *world) show() {
	snap := w.snapshot()
	if len(snap.Groups) == 0 {
		fmt.Fprintf(w.out, "  network: connected\n")
	} else {
		parts := make([]string, len(snap.Groups))
		for i, g := range snap.Groups {
			parts[i] = "[" + strings.Join(g, " ") + "]"
		}
		fmt.Fprintf(w.out, "  network: %s\n", w.paint("partitioned "+strings.Join(parts, " | "), ansiYellow))
	}

	header := []string{"node", "status"}
	for _, u := range w.users {
		header = append(header, demo.Key(u))
	}
	header = append(header, "hints held for others")

	var rows [][]string
	for _, n := range snap.Nodes {
		status := "up"
		if !n.Up {
			status = "DOWN"
		}
		name := n.ID
		if n.Replica {
			name += " *"
		}
		row := []string{name, status}
		for _, u := range w.users {
			row = append(row, versionsText(n.Carts[demo.Key(u)]))
		}
		row = append(row, w.hintsText(n.Hints))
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

// versionsText renders a cart's versions as "[a b] | [a c]", or "-".
func versionsText(vs []Version) string {
	if len(vs) == 0 {
		return "-"
	}
	parts := make([]string, len(vs))
	for i, v := range vs {
		parts[i] = "[" + strings.Join(v.Items, " ") + "]"
	}
	return strings.Join(parts, " | ")
}

// hintsText renders hints as "for n1: [bread milk]". The cart name is shown
// only when there is more than one cart.
func (w *world) hintsText(hs []HintView) string {
	if len(hs) == 0 {
		return "-"
	}
	parts := make([]string, len(hs))
	for i, h := range hs {
		label := "for " + h.For
		if len(w.users) > 1 {
			label += " " + h.Cart
		}
		parts[i] = label + ": " + versionsText(h.Versions)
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
