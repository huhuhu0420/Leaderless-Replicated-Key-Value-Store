package main

import (
	"bytes"
	"io"
	"regexp"
	"strings"
	"testing"
)

// hint matches a hint cell in the state view, e.g. "for n1: [bread milk]".
var hint = regexp.MustCompile(`for n[0-9]+: \[`)

// run plays the whole script and returns what it printed, without colors.
func run(t *testing.T, strict bool) string {
	t.Helper()
	var out bytes.Buffer
	w := setup(strict, 1, &out)
	w.echo = true
	if err := runScript(w, script); err != nil {
		t.Fatalf("script: %v\n%s", err, out.String())
	}
	return out.String()
}

// scene returns the output of scene n.
func scene(out string, n int) string {
	start := strings.Index(out, "== Scene "+string(rune('0'+n))+":")
	if start < 0 {
		return ""
	}
	rest := out[start+1:]
	if end := strings.Index(rest, "== Scene "); end >= 0 {
		return rest[:end]
	}
	return rest
}

func TestScriptSloppy(t *testing.T) {
	out := run(t, false)
	if strings.Contains(out, "FAILED") {
		t.Errorf("an operation failed with sloppy quorums:\n%s", out)
	}
	if s := scene(out, 2); !hint.MatchString(s) {
		t.Errorf("scene 2: no hints on a stand-in:\n%s", s)
	}
	if s := scene(out, 3); !strings.Contains(s, "[eggs milk] | [bread milk]") || hint.MatchString(s) {
		t.Errorf("scene 3: want both versions as siblings and no hints left:\n%s", s)
	}
	for _, n := range []int{4, 5, 6} {
		if s := scene(out, n); !strings.Contains(s, "2 concurrent versions") {
			t.Errorf("scene %d: the read did not see a conflict:\n%s", n, s)
		}
	}
	// Scene 7 ends with every replica caught up: the same single version.
	if rows := replicaRows(scene(out, 7)); len(rows) != 3 || rows[0] != rows[1] || rows[1] != rows[2] || strings.Contains(rows[0], "|") {
		t.Errorf("scene 7: want all three replicas repaired to one version, got %q", rows)
	}
}

// replicaRows returns the cart cell of each replica (marked *) in the last
// state table of out.
func replicaRows(out string) []string {
	last := out[strings.LastIndex(out, "network:"):]
	var rows []string
	for _, line := range strings.Split(last, "\n") {
		if f := strings.Fields(line); len(f) > 3 && f[1] == "*" {
			// node * status cart... hints: the cart is everything between.
			rows = append(rows, strings.Join(f[3:len(f)-1], " "))
		}
	}
	return rows
}

func TestScriptStrict(t *testing.T) {
	out := run(t, true)
	s := scene(out, 2)
	if !strings.Contains(s, "FAILED add: read:") || !strings.Contains(s, "ok alice-laptop added eggs") {
		t.Errorf("scene 2: want the laptop to succeed and the phone to fail:\n%s", s)
	}
	if hint.MatchString(out) {
		t.Errorf("hints appeared with sloppy quorum off:\n%s", out)
	}
}

// Every command a user may mistype is reported, not a panic.
func TestBadCommands(t *testing.T) {
	w := setup(false, 1, io.Discard)
	for _, line := range []string{
		"foo", "add", "add nobody n1 milk", "device a", "run soon", "drop 2",
		"crash n9", "restart n1", "partition n1", "scene x",
	} {
		if err := w.exec(line); err == nil {
			t.Errorf("%q: no error", line)
		}
	}
	w.exec("device d alice")
	if err := w.exec("write d n1"); err == nil {
		t.Error("write before read: no error")
	}
	if err := w.exec("add d n9 milk"); err == nil {
		t.Error("unknown node: no error")
	}
}

// frameAfter returns the first recorded frame of scene whose command starts
// with prefix.
func frameAfter(t *testing.T, frames []Snapshot, scene int, prefix string) Snapshot {
	t.Helper()
	for _, f := range frames {
		if f.Scene == scene && strings.HasPrefix(f.Command, prefix) {
			return f
		}
	}
	t.Fatalf("no frame in scene %d starting with %q", scene, prefix)
	return Snapshot{}
}

func hasHints(f Snapshot) bool {
	for _, n := range f.Nodes {
		if len(n.Hints) > 0 {
			return true
		}
	}
	return false
}

func TestRecordSloppy(t *testing.T) {
	frames, err := record(false, 1)
	if err != nil {
		t.Fatal(err)
	}
	phone := frameAfter(t, frames, 2, "add alice-phone")
	if phone.OK == nil || !*phone.OK {
		t.Errorf("phone add in scene 2: ok = %v, want true", phone.OK)
	}
	if f := frameAfter(t, frames, 2, "run"); !hasHints(f) || len(f.Groups) != 2 {
		t.Errorf("scene 2 after run: want hints and a 2-way partition, got %+v", f)
	}
	f := frameAfter(t, frames, 3, "run")
	two := false
	for _, n := range f.Nodes {
		two = two || len(n.Carts["cart:alice"]) == 2
	}
	if !two || hasHints(f) {
		t.Errorf("scene 3 after run: want a node with 2 versions and no hints left")
	}
	for _, fr := range frames {
		if fr.Command == "show" {
			t.Fatal("show was recorded as a step")
		}
	}
}

func TestRecordStrict(t *testing.T) {
	frames, err := record(true, 1)
	if err != nil {
		t.Fatal(err)
	}
	phone := frameAfter(t, frames, 2, "add alice-phone")
	if phone.OK == nil || *phone.OK || !strings.Contains(phone.Result, "add: read:") {
		t.Errorf("phone add in scene 2 = %+v, want a failed read", phone)
	}
	for _, f := range frames {
		if hasHints(f) {
			t.Fatalf("hints recorded with sloppy quorum off: %+v", f)
		}
	}
}

// record runs the whole script silently in one mode and returns its steps.
func record(strict bool, seed int64) ([]Snapshot, error) {
	w := setup(strict, seed, io.Discard)
	w.record = true
	if err := runScript(w, script); err != nil {
		return nil, err
	}
	return w.frames, nil
}

// runBoth plays the whole script in one mode and returns its terminal
// output and the world, for the variables.
func runBoth(t *testing.T, strict bool) (string, *world) {
	t.Helper()
	w := setup(strict, 1, io.Discard)
	var out bytes.Buffer
	w.out, w.screen, w.echo = &out, &out, true
	if err := runScript(w, script); err != nil {
		t.Fatal(err)
	}
	return out.String(), w
}

// lastLine returns the last line of s that starts with prefix (after
// leading spaces).
func lastLine(s, prefix string) string {
	lines := strings.Split(s, "\n")
	for i := len(lines) - 1; i >= 0; i-- {
		if strings.HasPrefix(strings.TrimSpace(lines[i]), prefix) {
			return strings.TrimSpace(lines[i])
		}
	}
	return ""
}

// Scene 4: during a partition the laptop removes the milk while the phone
// adds tea from a cart that still has it. With sloppy quorums both writes
// land, and the merge after the heal brings the milk back. With strict
// quorums the phone is refused and the removal holds.
func TestScriptRemovalComesBack(t *testing.T) {
	text, _ := runBoth(t, false)
	s4 := scene(text, 4)
	read := lastLine(s4, "ok alice-laptop read")
	if !strings.Contains(read, "2 concurrent versions") || !strings.Contains(read, " milk ") {
		t.Errorf("sloppy scene 4: final read %q, want 2 versions merged with the milk back", read)
	}
	rows := replicaRows(s4)
	for _, r := range rows {
		vs := strings.Split(r, " | ")
		if len(vs) != 2 || strings.Contains(vs[0], "milk") == strings.Contains(vs[1], "milk") {
			t.Errorf("sloppy scene 4: replica cart %q, want one version without milk and one with it", r)
		}
	}
	if len(rows) != 3 {
		t.Errorf("sloppy scene 4: %d replica rows", len(rows))
	}

	text, _ = runBoth(t, true)
	s4 = scene(text, 4)
	if !strings.Contains(s4, "FAILED add: read:") {
		t.Errorf("strict scene 4: the phone's add should fail:\n%s", s4)
	}
	if read := lastLine(s4, "ok alice-laptop read"); strings.Contains(read, "milk") || strings.Contains(read, "concurrent") {
		t.Errorf("strict scene 4: final read %q, want one version without milk", read)
	}
}

// Scene 8 in both modes: the forwarded write reaches the second replica
// while the first is down.
func TestScriptFailover(t *testing.T) {
	for _, strict := range []bool{false, true} {
		text, w := runBoth(t, strict)
		r0, r1, o0 := w.vars["$r0"], w.vars["$r1"], w.vars["$o0"]
		s8 := scene(text, 8)
		if want := "ok alice-phone added scarf via " + o0 + " \u2014 coordinated by " + r1; !strings.Contains(s8, want) {
			t.Errorf("strict=%v scene 8: want %q (failover past %s):\n%s", strict, want, r0, s8)
		}
	}
}

// Recorded frames carry each sibling's dot.
func TestRecordDots(t *testing.T) {
	frames, err := record(false, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range frames[len(frames)-1].Nodes {
		for _, v := range n.Carts["cart:alice"] {
			if !regexp.MustCompile(`^\(n[0-9]+,[0-9]+\)$`).MatchString(v.Dot) {
				t.Errorf("%s: dot %q, want like (n5,3)", n.ID, v.Dot)
			}
		}
	}
}
