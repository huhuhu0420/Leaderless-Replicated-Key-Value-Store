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
