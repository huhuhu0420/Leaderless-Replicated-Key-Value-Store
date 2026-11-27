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
	for _, n := range []int{4, 5} {
		if s := scene(out, n); !strings.Contains(s, "2 concurrent versions") {
			t.Errorf("scene %d: the read did not see a conflict:\n%s", n, s)
		}
	}
	// Scene 6 ends with every replica caught up.
	s := scene(out, 6)
	last := s[strings.LastIndex(s, "network:"):]
	if strings.Count(last, "[bread eggs hat jacket milk socks]") != 3 {
		t.Errorf("scene 6: want all three replicas repaired:\n%s", last)
	}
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

// Scenes 7 and 8 in both modes: the forwarded write reaches the second
// replica while the first is down, and the merge brings the removed hat
// back.
func TestScriptFailoverAndRemoval(t *testing.T) {
	for _, strict := range []bool{false, true} {
		w := setup(strict, 1, io.Discard)
		var out bytes.Buffer
		w.out, w.screen, w.echo = &out, &out, true
		if err := runScript(w, script); err != nil {
			t.Fatal(err)
		}
		text := out.String()
		r0, r1, o0 := w.vars["$r0"], w.vars["$r1"], w.vars["$o0"]

		s7 := scene(text, 7)
		if want := "ok alice-phone added scarf via " + o0 + " — coordinated by " + r1; !strings.Contains(s7, want) {
			t.Errorf("strict=%v scene 7: want %q (failover past %s):\n%s", strict, want, r0, s7)
		}

		s8 := scene(text, 8)
		if !strings.Contains(s8, "removed hat") || !strings.Contains(s8, "2 concurrent versions") {
			t.Errorf("strict=%v scene 8: want the removal and a 2-version read:\n%s", strict, s8)
		}
		lastRead := s8[strings.LastIndex(s8, "ok alice-laptop read"):]
		lastRead = lastRead[:strings.Index(lastRead, "\n")]
		if !strings.Contains(lastRead, " hat ") {
			t.Errorf("strict=%v scene 8: the merged read %q should have the hat back", strict, lastRead)
		}
		// Only the hat differs between the two versions.
		f := w.snapshot().Nodes[0].Carts["cart:alice"]
		if len(f) != 2 || len(f[1].Items)-len(f[0].Items) != 2 { // the other one also has gloves
			t.Errorf("strict=%v scene 8 versions = %+v, want the same cart without hat, and with hat and gloves", strict, f)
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
