package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

type client struct {
	t   *testing.T
	srv *httptest.Server
}

func newClient(t *testing.T) *client {
	srv := httptest.NewServer(newServer(1).handler())
	t.Cleanup(srv.Close)
	return &client{t, srv}
}

func (c *client) post(path string, body any) response {
	c.t.Helper()
	b, _ := json.Marshal(body)
	res, err := http.Post(c.srv.URL+path, "application/json", bytes.NewReader(b))
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(res.Body)
		c.t.Fatalf("POST %s: %s: %s", path, res.Status, msg)
	}
	var r response
	if err := json.NewDecoder(res.Body).Decode(&r); err != nil {
		c.t.Fatal(err)
	}
	return r
}

func (c *client) exec(line string) response {
	c.t.Helper()
	return c.post("/exec", map[string]string{"line": line})
}

func last(t *testing.T, r response) Snapshot {
	t.Helper()
	if len(r.Frames) == 0 {
		t.Fatalf("no frames in %+v", r)
	}
	return r.Frames[len(r.Frames)-1]
}

func TestServerPage(t *testing.T) {
	c := newClient(t)
	res, err := http.Get(c.srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusOK || !strings.Contains(string(body), "<svg id=\"net\"") {
		t.Errorf("GET /: %s, %d bytes", res.Status, len(body))
	}

	res, err = http.Get(c.srv.URL + "/state")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var r response
	if err := json.NewDecoder(res.Body).Decode(&r); err != nil || r.Mode != modeScript || len(r.Frames) == 0 {
		t.Errorf("GET /state = %+v, %v; want the sloppy world with its first steps", r, err)
	}
	if !strings.HasPrefix(r.UpNext, "scene 1") {
		t.Errorf("up next = %q, want scene 1", r.UpNext)
	}
}

func TestServerExec(t *testing.T) {
	c := newClient(t)
	f := last(t, c.exec("add alice-phone n1 milk"))
	if f.OK == nil || !*f.OK {
		t.Errorf("add: %+v, want ok", f)
	}
	if r := c.exec("foo"); r.Error == "" || len(r.Frames) != 0 {
		t.Errorf("unknown command: %+v, want an error and no step", r)
	}
	if r := c.exec("help"); !strings.Contains(r.Text, "commands:") {
		t.Errorf("help: text %q", r.Text)
	}
	f = last(t, c.exec("crash n1"))
	for _, n := range f.Nodes {
		if n.ID == "n1" && n.Up {
			t.Error("n1 still up after crash")
		}
	}
	// Variables work from the browser too.
	if f := last(t, c.exec("partition $r0,$r1,alice-laptop | $r2,$o0,$o1,alice-phone")); len(f.Groups) != 2 {
		t.Errorf("partition: groups %v", f.Groups)
	}
}

// stepUntil calls /step until done says stop, failing if the script ends.
func (c *client) stepUntil(done func(Snapshot) bool) response {
	c.t.Helper()
	for range 200 {
		r := c.post("/step", nil)
		if r.Error != "" {
			c.t.Fatalf("/step: %s", r.Error)
		}
		if done(last(c.t, r)) {
			return r
		}
	}
	c.t.Fatal("condition never met")
	return response{}
}

func TestServerStep(t *testing.T) {
	c := newClient(t)
	total := c.post("/reset", map[string]string{"mode": modeScript}).Total
	for {
		r := c.post("/step", nil)
		if r.Error != "" {
			if r.UpNext != "" || len(r.Frames) != 0 {
				t.Errorf("past the end: %+v, want no next step and no frames", r)
			}
			break
		}
		if len(r.Frames) != 1 || r.Total != total+1 {
			t.Fatalf("/step added %d frames (total %d -> %d), want exactly one", len(r.Frames), total, r.Total)
		}
		total = r.Total
	}
	if total < 30 {
		t.Errorf("only %d steps in the whole script", total)
	}
}

// A scene start is a step of its own, and the say lines that follow it
// arrive together as the next step.
func TestServerStepNarration(t *testing.T) {
	c := newClient(t)
	f := last(t, c.post("/step", nil))
	if f.Scene != 1 || f.Command != "" || len(f.Narration) != 0 {
		t.Errorf("first step = %+v, want the bare start of scene 1", f)
	}
	f = last(t, c.post("/step", nil))
	if len(f.Narration) != 2 { // "Five nodes..." and the sloppy "Quorums..."
		t.Errorf("second step narration = %q, want both say lines", f.Narration)
	}
	if r := c.post("/step", nil); !strings.HasPrefix(last(t, r).Command, "add alice-laptop") {
		t.Errorf("third step = %q, want the first add", last(t, r).Command)
	}
	if f := last(t, c.stepUntil(func(f Snapshot) bool { return len(f.Groups) == 2 })); f.Scene != 2 {
		t.Errorf("partitioned in scene %d, want 2", f.Scene)
	}
}

func TestServerResetStrict(t *testing.T) {
	c := newClient(t)
	c.exec("add alice-phone n1 milk")
	r := c.post("/reset", map[string]string{"mode": modeStrict})
	if r.Mode != modeStrict || r.Total != len(r.Frames) {
		t.Fatalf("reset: %+v, want strict with the whole (fresh) history", r)
	}
	for _, f := range r.Frames {
		for _, n := range f.Nodes {
			if len(n.Carts["cart:alice"]) != 0 {
				t.Fatal("reset kept the old cart")
			}
		}
	}
	f := last(t, c.stepUntil(func(f Snapshot) bool { return strings.HasPrefix(f.Command, "add alice-phone") }))
	if f.OK == nil || *f.OK {
		t.Errorf("strict scene 2: phone add %+v, want it to fail", f)
	}
	// Strict mode narration: "say Five nodes" then, past the sloppy line,
	// the strict "Quorums" line, all in one step.
	c.post("/reset", map[string]string{"mode": modeStrict})
	c.post("/step", nil)
	if f := last(t, c.post("/step", nil)); len(f.Narration) != 2 || !strings.Contains(f.Narration[1], "strict") {
		t.Errorf("strict narration = %q, want the general and the strict line", f.Narration)
	}
}

// Typing a command that changes the cluster marks the run off script;
// /rejoin then gives exactly the state and history of a clean run that got
// as far, and the script carries on from there.
func TestServerRejoin(t *testing.T) {
	c := newClient(t)
	for range 12 { // into scene 2
		c.post("/step", nil)
	}
	if r := c.exec("help"); r.Off {
		t.Error("help marked the run off script")
	}
	c.exec("crash $r0")
	if r := c.exec("add alice-phone $r1 socks"); !r.Off {
		t.Error("crash and add did not mark the run off script")
	}

	r := c.post("/rejoin", nil)
	if r.Off || r.Error != "" {
		t.Fatalf("rejoin: %+v", r)
	}

	clean := newClient(t)
	var want response
	for range 12 {
		want = clean.post("/step", nil)
	}
	got, _ := json.Marshal(r.Frames)
	exp, _ := json.Marshal(clean.post("/rejoin", nil).Frames) // a clean rejoin is a no-op replay
	if string(got) != string(exp) || r.Total != want.Total || r.UpNext != want.UpNext {
		t.Errorf("rejoined run differs from a clean run: total %d vs %d, up next %q vs %q",
			r.Total, want.Total, r.UpNext, want.UpNext)
	}
	for _, n := range last(t, r).Nodes {
		if !n.Up {
			t.Errorf("%s still down after rejoin", n.ID)
		}
		for _, v := range n.Carts["cart:alice"] {
			for _, item := range v.Items {
				if item == "socks" {
					t.Errorf("%s still has the typed-in socks", n.ID)
				}
			}
		}
	}
	if s := c.post("/step", nil); s.Error != "" || s.Total != r.Total+1 {
		t.Errorf("step after rejoin: %+v", s)
	}
}

// Rejoin keeps the mode.
func TestServerRejoinStrict(t *testing.T) {
	c := newClient(t)
	c.post("/reset", map[string]string{"mode": modeStrict})
	c.post("/step", nil)
	c.exec("crash n1")
	if r := c.post("/rejoin", nil); r.Mode != modeStrict {
		t.Errorf("rejoin switched mode to %s", r.Mode)
	}
}

// Basic mode: N=3, R=2, W=2 strict, no script. Switching back gives the
// script from its start.
func TestServerBasicMode(t *testing.T) {
	c := newClient(t)
	c.post("/step", nil)
	r := c.post("/reset", map[string]string{"mode": modeBasic})
	if r.Mode != modeBasic || r.Scripted || r.UpNext != "" {
		t.Fatalf("basic reset: %+v, want no script", r)
	}
	if s := c.post("/step", nil); s.Error == "" {
		t.Error("/step in basic mode: no error")
	}
	if f := last(t, c.exec("add alice-phone n1 milk")); f.OK == nil || !*f.OK {
		t.Errorf("add in basic mode: %+v", f)
	}
	// Strict quorum: the side with one replica cannot write.
	c.exec("partition $r0,$r1,alice-laptop | $r2,$o0,$o1,alice-phone")
	if f := last(t, c.exec("add alice-phone $r2 tea")); f.OK == nil || *f.OK {
		t.Errorf("add on the one-replica side in basic mode: %+v, want it to fail", f)
	}

	r = c.post("/reset", map[string]string{"mode": modeScript})
	if !r.Scripted || !strings.HasPrefix(r.UpNext, "scene 1") {
		t.Errorf("back to the script: %+v, want it from scene 1", r)
	}
}

func frameJSON(t *testing.T, fs []Snapshot) string {
	t.Helper()
	b, err := json.Marshal(fs)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Acting while looking at an earlier step drops the later steps and carries
// on from that step's exact state.
func TestServerRewind(t *testing.T) {
	c := newClient(t)
	var r response
	for range 12 {
		r = c.post("/step", nil)
	}
	full := c.post("/rejoin", nil).Frames // the whole history, unchanged
	if len(full) != r.Total {
		t.Fatalf("history has %d steps, want %d", len(full), r.Total)
	}

	// Next from step 6: the same step 7 as before, and nothing after it.
	at := 5
	s := c.post("/step", map[string]any{"at": at})
	if !s.Replace || s.Total != at+2 {
		t.Fatalf("step at %d: replace %v, total %d; want the history cut to %d steps", at, s.Replace, s.Total, at+2)
	}
	if frameJSON(t, s.Frames) != frameJSON(t, full[:at+2]) {
		t.Error("replayed history differs from the original")
	}

	// A typed command from step 4: steps 5.. are gone, the command is step 5.
	at = 3
	e := c.post("/exec", map[string]any{"line": "crash n1", "at": at})
	if e.Total != at+2 || last(t, e).Command != "crash n1" {
		t.Fatalf("exec at %d: total %d, last %q", at, e.Total, last(t, e).Command)
	}
	if frameJSON(t, e.Frames[:at+1]) != frameJSON(t, full[:at+1]) {
		t.Error("steps before the rewind point changed")
	}
	if !e.Off {
		t.Error("typed command after rewind: not marked off script")
	}

	// Rewinding to before the typed command clears the off-script mark, and
	// the script picks up where that step was.
	b := c.post("/step", map[string]any{"at": at})
	if b.Off || frameJSON(t, b.Frames) != frameJSON(t, full[:at+2]) {
		t.Errorf("step at %d after a typed command: off %v, or history differs", at, b.Off)
	}

	// "at" equal to the latest step changes nothing.
	n := c.post("/step", map[string]any{"at": b.Total - 1})
	if n.Replace || n.Total != b.Total+1 {
		t.Errorf("step at the latest step: replace %v, total %d", n.Replace, n.Total)
	}
}

func basic(t *testing.T, c *client, settings map[string]any) response {
	t.Helper()
	body := map[string]any{"mode": modeBasic}
	for k, v := range settings {
		body[k] = v
	}
	return c.post("/reset", body)
}

func nodeView(t *testing.T, f Snapshot, id string) NodeView {
	t.Helper()
	for _, n := range f.Nodes {
		if n.ID == id {
			return n
		}
	}
	t.Fatalf("no node %s", id)
	return NodeView{}
}

func TestServerSettings(t *testing.T) {
	c := newClient(t)
	r := basic(t, c, map[string]any{"n": 3, "r": 1, "w": 1, "sloppy": true, "repair": false, "seed": 7})
	if want := (settings{N: 3, R: 1, W: 1, Sloppy: true, Repair: false, Seed: 7}); r.Error != "" || r.Config != want {
		t.Fatalf("settings = %+v (error %q), want %+v", r.Config, r.Error, want)
	}
	// Invalid settings change nothing.
	before := r.Total
	bad := basic(t, c, map[string]any{"r": 4})
	if bad.Error == "" || bad.Config.R != 1 || bad.Total != before {
		t.Errorf("R=4 with N=3: %+v, want an error and the old cluster", bad)
	}
	// Settings left out keep their value, also across a script mode.
	c.post("/reset", map[string]string{"mode": modeScript})
	if r := basic(t, c, nil); r.Config.R != 1 || r.Config.Seed != 7 {
		t.Errorf("basic again: %+v, want the earlier settings", r.Config)
	}
}

// crashat: the coordinator dies right after persisting the write locally.
// The write's outcome is not OK (property 2c), it is on the coordinator's
// disk only, and after a restart the coordinator's next dot is fresh.
func TestServerCrashAtCoordinator(t *testing.T) {
	c := newClient(t)
	basic(t, c, nil)
	first := last(t, c.exec("add alice-phone $r0 milk"))
	if first.OK == nil || !*first.OK {
		t.Fatalf("first add: %+v", first)
	}
	if f := last(t, c.exec("crashat $r0 coord.after_local_persist")); nodeView(t, f, "n5").Armed == "" {
		t.Errorf("armed failpoint not shown: %+v", nodeView(t, f, "n5"))
	}
	f := last(t, c.exec("add alice-phone $r0 tea"))
	if f.OK != nil && *f.OK {
		t.Errorf("add through a coordinator that crashed mid-write reported OK")
	}
	if !strings.Contains(f.Event, "n5 crashed at failpoint coord.after_local_persist") {
		t.Errorf("event = %q", f.Event)
	}
	n5 := nodeView(t, f, "n5")
	if n5.Up || n5.Armed != "" {
		t.Errorf("n5 after the failpoint: %+v, want down and disarmed", n5)
	}
	hasTea := func(n NodeView) bool {
		for _, v := range n.Carts["cart:alice"] {
			if slices.Contains(v.Items, "tea") {
				return true
			}
		}
		return false
	}
	if !hasTea(n5) || hasTea(nodeView(t, f, "n1")) || hasTea(nodeView(t, f, "n2")) {
		t.Error("tea should be on the crashed coordinator's disk only")
	}

	c.exec("restart $r0")
	again := last(t, c.exec("add alice-phone $r0 jam"))
	if again.OK == nil || !*again.OK || !strings.Contains(again.Result, "dot (n5,3)") {
		t.Errorf("after restart: %q, want a fresh dot (n5,3): (n5,1) milk, (n5,2) tea, never reused", again.Result)
	}
}

// crashat on a replica's log: half a record is written, the node crashes,
// recovery truncates the torn tail. The write still succeeds (W met by the
// others) and the replica does not have it.
func TestServerCrashAtTornTail(t *testing.T) {
	c := newClient(t)
	basic(t, c, nil)
	c.exec("crashat $r1 storage.mid_record")
	f := last(t, c.exec("add alice-phone $r0 milk"))
	if f.OK == nil || !*f.OK || !strings.Contains(f.Event, "n1 crashed at failpoint storage.mid_record") {
		t.Fatalf("add with a torn replica write: ok %v, result %q, event %q", f.OK, f.Result, f.Event)
	}
	if n1 := nodeView(t, f, "n1"); n1.Up || len(n1.Carts["cart:alice"]) != 0 {
		t.Errorf("n1 = %+v, want down with nothing recovered", n1)
	}
}

func TestServerCrashAtErrors(t *testing.T) {
	c := newClient(t)
	for _, line := range []string{"crashat n9 coord.after_ack", "crashat n1 nope", "crashat n1 coord.after_ack 0", "crashat n1"} {
		if r := c.exec(line); r.Error == "" {
			t.Errorf("%q: no error", line)
		}
	}
	c.exec("crashat n1 coord.after_ack")
	if r := c.exec("crashat n1 coord.before_reply"); r.Error == "" {
		t.Error("second failpoint on the same node: no error")
	}
}

// blind: a write with no context is a new sibling next to what is stored.
func TestServerBlind(t *testing.T) {
	c := newClient(t)
	basic(t, c, nil)
	c.exec("add alice-phone $r0 milk")
	f := last(t, c.exec("blind alice-laptop $r0 tea"))
	if vs := nodeView(t, f, "n5").Carts["cart:alice"]; len(vs) != 2 {
		t.Errorf("after blind: %+v, want 2 siblings", vs)
	}
}

// Rewind stays exact with failpoints in the log.
func TestServerRewindWithCrashAt(t *testing.T) {
	c := newClient(t)
	basic(t, c, nil)
	c.exec("crashat $r0 coord.after_local_persist")
	c.exec("add alice-phone $r0 tea")
	full := c.exec("restart $r0")
	c.exec("add alice-phone $r1 jam")
	at := full.Total - 1 // back to just after the restart
	r := c.post("/exec", map[string]any{"line": "add alice-phone $r0 jam", "at": at})
	if !r.Replace || r.Total != at+2 {
		t.Fatalf("rewind: replace %v total %d", r.Replace, r.Total)
	}
	if f := last(t, r); f.OK == nil || !*f.OK || !strings.Contains(f.Result, "dot (n5,2)") {
		t.Errorf("after rewind: %q, want the same fresh dot as without the rewind", f.Result)
	}
}
