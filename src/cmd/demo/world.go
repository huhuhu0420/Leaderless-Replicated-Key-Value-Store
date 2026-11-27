package main

import (
	"bufio"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"dynamo/core"
	"dynamo/demo"
	"dynamo/harness"
	"dynamo/simnet"
)

// world is the demo's state: the cluster, the devices (one shopper each),
// the last draft each device read, and what the state view remembers.
type world struct {
	c      *harness.Cluster
	sloppy bool
	faults simnet.Faults

	devices map[string]*device // by name, which is also the client's NodeID
	users   []string           // carts to show, in creation order
	groups  [][]core.NodeID    // current partition, nil when healed
	vars    map[string]string  // $r0, $o1, ... substituted into commands

	screen io.Writer // the real output
	out    io.Writer // screen, or io.Discard while skipping scenes
	color  bool
	prev   map[string]string // state view cells shown last time

	echo  bool          // print each command before running it (script mode)
	step  bool          // pause before each scene after the first
	in    *bufio.Reader // where pauses read Enter from
	scene int           // scene being run, 0 before the first
	title string        // its title
	only  int           // -scene: show just this scene (0: all)
	done  bool          // -scene: the requested scene has ended

	// -serve: every step is recorded as a Snapshot for the web view.
	record     bool
	frames     []Snapshot
	lastOK     *bool // outcome of the step being run, for its frame
	lastResult string

	armed map[core.NodeID]string // node -> failpoint it will crash at (crashat)
}

type device struct {
	user    string
	shopper *demo.Shopper
	draft   *demo.Draft // last successful Read, used by write
}

func newWorld(c *harness.Cluster, sloppy bool, faults simnet.Faults, screen io.Writer) *world {
	w := &world{
		c:       c,
		sloppy:  sloppy,
		faults:  faults,
		devices: map[string]*device{},
		vars:    map[string]string{},
		screen:  screen,
		out:     screen,
		prev:    map[string]string{},
	}
	// $r0..$r2 are alice's replicas in preference order, $o0.. the others,
	// so the script works whatever the ring places where.
	reps := c.Replicas(demo.Key("alice"))
	others := 0
	for _, id := range c.Cfg.Nodes {
		if i := slices.Index(reps, id); i >= 0 {
			w.vars[fmt.Sprintf("$r%d", i)] = string(id)
		} else {
			w.vars[fmt.Sprintf("$o%d", others)] = string(id)
			others++
		}
	}
	return w
}

// exec runs one command line. Failed store operations are part of the show
// and are printed; only a malformed command returns an error.
func (w *world) exec(line string) error {
	line = strings.TrimSpace(line)
	if line == "" || strings.HasPrefix(line, "#") {
		return nil
	}
	// "sloppy: ..." and "strict: ..." run in one mode only, so one script
	// narrates both runs.
	if rest, ok := strings.CutPrefix(line, "sloppy:"); ok {
		if !w.sloppy {
			return nil
		}
		line = strings.TrimSpace(rest)
	} else if rest, ok := strings.CutPrefix(line, "strict:"); ok {
		if w.sloppy {
			return nil
		}
		line = strings.TrimSpace(rest)
	}
	for k, v := range w.vars {
		line = strings.ReplaceAll(line, k, v)
	}

	cmd, args, _ := strings.Cut(line, " ")
	args = strings.TrimSpace(args)
	f := strings.Fields(args)

	if cmd == "scene" {
		return w.startScene(args)
	}
	if w.done {
		return nil
	}
	if cmd == "say" {
		fmt.Fprintf(w.out, "%s\n", w.paint(args, ansiBold))
		w.recordSay(args)
		return nil
	}
	if w.echo {
		fmt.Fprintf(w.out, "%s\n", w.paint("> "+line, ansiDim))
	}

	w.lastOK, w.lastResult = nil, ""
	if err := w.run(cmd, args, f); err != nil {
		return err
	}
	event := w.firedFailpoints()
	// show, help and where change nothing, and the replay always shows the
	// state, so they are not steps of their own.
	if w.record && cmd != "show" && cmd != "help" && cmd != "where" {
		s := w.snapshot()
		s.Command, s.OK, s.Result, s.Event = line, w.lastOK, w.lastResult, event
		w.frames = append(w.frames, s)
	}
	return nil
}

// firedFailpoints reports, and forgets, every armed failpoint whose node is
// now down: the crash happened during the command just run.
func (w *world) firedFailpoints() string {
	var fired []string
	for _, id := range w.c.Cfg.Nodes {
		if fp, ok := w.armed[id]; ok && !w.c.Up(id) {
			fired = append(fired, fmt.Sprintf("%s crashed at failpoint %s", id, fp))
			delete(w.armed, id)
		}
	}
	msg := strings.Join(fired, "; ")
	if msg != "" {
		fmt.Fprintf(w.out, "  %s %s\n", w.paint("CRASH", ansiRed+ansiBold), msg)
	}
	return msg
}

// recordSay adds narration to the replay. Consecutive say lines form one
// step, shown before the command that follows them.
func (w *world) recordSay(text string) {
	if !w.record {
		return
	}
	if n := len(w.frames); n > 0 && w.frames[n-1].Command == "" && len(w.frames[n-1].Narration) > 0 {
		w.frames[n-1].Narration = append(w.frames[n-1].Narration, text)
		return
	}
	s := w.snapshot()
	s.Narration = []string{text}
	w.frames = append(w.frames, s)
}

// run executes one command; exec has already parsed and echoed it.
func (w *world) run(cmd, args string, f []string) error {
	switch cmd {
	case "device": // device <name> <user>
		if len(f) != 2 {
			return fmt.Errorf("usage: device <name> <user>")
		}
		if _, ok := w.devices[f[0]]; ok {
			return fmt.Errorf("device %q already exists", f[0])
		}
		w.devices[f[0]] = &device{
			user:    f[1],
			shopper: demo.NewShopper(f[1], w.c.NewClient(core.NodeID(f[0])), w.c.Net),
		}
		if !slices.Contains(w.users, f[1]) {
			w.users = append(w.users, f[1])
		}
		w.where(f[1])
	case "where": // where <user>
		if len(f) != 1 {
			return fmt.Errorf("usage: where <user>")
		}
		w.where(f[0])
	case "add": // add <device> <node> <item>
		d, err := w.device(f, 3, "add <device> <node> <item>")
		if err != nil {
			return err
		}
		w.wrote(d, d.shopper.Add(core.NodeID(f[1]), f[2]), "%s added %s via %s", f[0], f[2], f[1])
	case "read": // read <device> <node>
		d, err := w.device(f, 2, "read <device> <node>")
		if err != nil {
			return err
		}
		dr, rerr := d.shopper.Read(core.NodeID(f[1]))
		if rerr != nil {
			w.result(rerr, "")
			return nil
		}
		d.draft = &dr
		msg := fmt.Sprintf("%s read %s via %s", f[0], items(dr.Cart), f[1])
		note := ""
		if dr.Siblings > 1 {
			dots := make([]string, len(dr.Dots))
			for i, dot := range dr.Dots {
				dots[i] = dotText(dot)
			}
			conflict := fmt.Sprintf("%d concurrent versions %s, merged by the cart", dr.Siblings, strings.Join(dots, " "))
			msg += " \u2014 " + conflict
			note = w.paint("   <- "+conflict, ansiYellow)
		}
		w.outcome(true, msg)
		fmt.Fprintf(w.out, "  %s %s read %s via %s%s\n", w.paint("ok", ansiGreen), f[0], items(dr.Cart), f[1], note)
	case "write": // write <device> <node> [items...]
		d, err := w.device(f, -2, "write <device> <node> [items...]")
		if err != nil {
			return err
		}
		if d.draft == nil {
			return fmt.Errorf("%s has not read the cart yet", f[0])
		}
		what := "the merged cart back"
		if len(f) > 2 {
			what = strings.Join(f[2:], ", ")
		}
		w.wrote(d, d.shopper.Write(core.NodeID(f[1]), *d.draft, f[2:]...), "%s wrote %s via %s", f[0], what, f[1])
	case "blind": // blind <device> <node> <item>
		d, err := w.device(f, 3, "blind <device> <node> <item>")
		if err != nil {
			return err
		}
		// No context: concurrent with every stored version, so it is kept
		// as a new sibling next to them.
		w.wrote(d, d.shopper.Set(core.NodeID(f[1]), demo.Draft{}, f[2]), "%s wrote [%s] blind (no context) via %s", f[0], f[2], f[1])
	case "crashat": // crashat <node> <failpoint> [nth]
		if len(f) < 2 || len(f) > 3 {
			return fmt.Errorf("usage: crashat <node> <failpoint> [nth]  (failpoints: %s)", strings.Join(failpointNames(), ", "))
		}
		id := core.NodeID(f[0])
		if !slices.Contains(w.c.Cfg.Nodes, id) {
			return fmt.Errorf("unknown node %q", f[0])
		}
		if !w.c.Up(id) {
			return fmt.Errorf("%s is down; restart it first", id)
		}
		if !slices.Contains(failpointNames(), f[1]) {
			return fmt.Errorf("unknown failpoint %q (one of: %s)", f[1], strings.Join(failpointNames(), ", "))
		}
		nth := 1
		if len(f) == 3 {
			n, err := strconv.Atoi(f[2])
			if err != nil || n < 1 {
				return fmt.Errorf("nth must be a number >= 1")
			}
			nth = n
		}
		if _, ok := w.armed[id]; ok {
			return fmt.Errorf("%s already has a failpoint armed", id)
		}
		w.c.CrashAt(id, f[1], nth)
		if w.armed == nil {
			w.armed = map[core.NodeID]string{}
		}
		w.armed[id] = fmt.Sprintf("%s (hit %d)", f[1], nth)
		w.outcome(true, fmt.Sprintf("%s will crash at %s, hit %d from now", id, f[1], nth))
		fmt.Fprintf(w.out, "  %s %s\n", w.paint("armed", ansiYellow), w.lastResult)
	case "remove": // remove <device> <node> <item>
		d, err := w.device(f, 3, "remove <device> <node> <item>")
		if err != nil {
			return err
		}
		if d.draft == nil {
			return fmt.Errorf("%s has not read the cart yet", f[0])
		}
		keep := slices.DeleteFunc(d.draft.Cart.Items(), func(it string) bool { return it == f[2] })
		w.wrote(d, d.shopper.Set(core.NodeID(f[1]), *d.draft, keep...), "%s removed %s via %s", f[0], f[2], f[1])
	case "partition": // partition a,b,dev | c,d,dev2
		groups, err := parseGroups(args)
		if err != nil {
			return err
		}
		w.groups = groups
		w.c.Net.Partition(groups...)
	case "heal":
		w.groups = nil
		w.c.Net.Heal()
	case "run": // run <duration>
		d, err := time.ParseDuration(args)
		if err != nil || d < 0 {
			return fmt.Errorf("usage: run <duration>, e.g. run 500ms")
		}
		w.c.Net.RunFor(d)
	case "crash", "restart": // crash <node>
		id := core.NodeID(args)
		if !slices.Contains(w.c.Cfg.Nodes, id) {
			return fmt.Errorf("unknown node %q", args)
		}
		up := w.c.Up(id)
		if cmd == "crash" && !up {
			return fmt.Errorf("%s is already down", id)
		}
		if cmd == "restart" && up {
			return fmt.Errorf("%s is already up", id)
		}
		if cmd == "crash" {
			w.c.Crash(id)
		} else {
			w.c.Restart(id)
		}
	case "drop": // drop <rate>
		r, err := strconv.ParseFloat(args, 64)
		if err != nil || r < 0 || r > 1 {
			return fmt.Errorf("usage: drop <rate in [0,1]>")
		}
		w.faults.DropRate = r
		w.c.Net.SetFaults(w.faults)
	case "show":
		w.show()
	case "help":
		fmt.Fprint(w.out, helpText)
	default:
		return fmt.Errorf("unknown command %q (try help)", cmd)
	}
	return nil
}

// where prints the nodes that store user's cart, in preference order: the
// first is where a forwarded request goes first, and the rest are tried
// next if it does not answer. The others can only hold the cart as hints.
func (w *world) where(user string) {
	key := demo.Key(user)
	reps := w.c.Replicas(key)
	var others []core.NodeID
	for _, id := range w.c.Cfg.Nodes {
		if !slices.Contains(reps, id) {
			others = append(others, id)
		}
	}
	fmt.Fprintf(w.out, "  %s replicas: %s   (hints only: %s)\n",
		key, w.paint(strings.Join(ids(reps), " "), ansiBold), strings.Join(ids(others), " "))
}

// device looks up the device f[0], checks that f[1] is a node, and checks
// the argument count: exactly n, or at least -n when n is negative.
func (w *world) device(f []string, n int, usage string) (*device, error) {
	if (n >= 0 && len(f) != n) || (n < 0 && len(f) < -n) {
		return nil, fmt.Errorf("usage: %s", usage)
	}
	d, ok := w.devices[f[0]]
	if !ok {
		return nil, fmt.Errorf("unknown device %q (create it with: device <name> <user>)", f[0])
	}
	if !slices.Contains(w.c.Cfg.Nodes, core.NodeID(f[1])) {
		return nil, fmt.Errorf("unknown node %q", f[1])
	}
	return d, nil
}

// result prints the outcome of a store operation.
func (w *world) result(err error, format string, a ...any) {
	if err != nil {
		w.outcome(false, err.Error())
		fmt.Fprintf(w.out, "  %s %v\n", w.paint("FAILED", ansiRed), err)
		return
	}
	msg := fmt.Sprintf(format, a...)
	w.outcome(true, msg)
	fmt.Fprintf(w.out, "  %s %s\n", w.paint("ok", ansiGreen), msg)
}

// wrote is result for a write: on success it also says which replica
// coordinated it and the version (dot) it assigned.
func (w *world) wrote(d *device, err error, format string, a ...any) {
	if err == nil {
		dot := d.shopper.LastDot()
		format += " \u2014 coordinated by %s, dot %s"
		a = append(a, dot.Node, dotText(dot))
	}
	w.result(err, format, a...)
}

// outcome remembers how the step went, for its recorded frame.
func (w *world) outcome(ok bool, msg string) {
	w.lastOK, w.lastResult = &ok, msg
}

// startScene handles "scene <n> <title>". Scenes before -scene still run,
// to build up the state, but print nothing; the script stops after it.
func (w *world) startScene(args string) error {
	num, title, _ := strings.Cut(args, " ")
	n, err := strconv.Atoi(num)
	if err != nil {
		return fmt.Errorf("usage: scene <number> <title>")
	}
	if w.done || (w.only > 0 && w.scene == w.only) {
		w.done = true
		return nil
	}
	if w.step && w.scene > 0 && w.out == w.screen {
		w.pause()
	}
	w.scene, w.title = n, title
	w.out = w.screen
	if w.record {
		w.frames = append(w.frames, w.snapshot())
	}
	if w.only > 0 && n < w.only {
		w.out = io.Discard
		return nil
	}
	fmt.Fprintf(w.out, "\n%s\n", w.paint(fmt.Sprintf("== Scene %d: %s ==", n, title), ansiBold+ansiCyan))
	return nil
}

func (w *world) pause() {
	fmt.Fprint(w.out, w.paint("\n[press Enter to continue]", ansiDim))
	if w.in != nil {
		w.in.ReadString('\n')
	}
}

func parseGroups(s string) ([][]core.NodeID, error) {
	var groups [][]core.NodeID
	for _, part := range strings.Split(s, "|") {
		var g []core.NodeID
		for _, id := range strings.Split(part, ",") {
			if id = strings.TrimSpace(id); id != "" {
				g = append(g, core.NodeID(id))
			}
		}
		if len(g) == 0 {
			return nil, fmt.Errorf("usage: partition a,b | c,d (no empty group)")
		}
		groups = append(groups, g)
	}
	if len(groups) < 2 {
		return nil, fmt.Errorf("usage: partition a,b | c,d (at least two groups)")
	}
	return groups, nil
}

// failpointNames lists the failpoints crashat accepts.
func failpointNames() []string {
	return []string{
		core.FPCoordAfterLocalPersist, core.FPCoordAfterAck, core.FPCoordBeforeReply,
		core.FPReplicaBeforeAck, core.FPStorageMidRecord, core.FPStorageBeforeFsync,
	}
}

func items(c demo.Cart) string { return "[" + strings.Join(c.Items(), " ") + "]" }

const helpText = `commands:
  device <name> <user>          a client device shopping for user's cart
  where <user>                  which nodes store user's cart
  add <device> <node> <item>    read the cart and add item, through node
  read <device> <node>          read and merge the cart; kept for write
  write <device> <node> [items] write the last read cart plus items
  remove <device> <node> <item> write the last read cart without item
  blind <device> <node> <item>  write [item] with no context: a new sibling
  crashat <node> <fp> [nth]     crash node the nth time it reaches failpoint fp:
      coord.after_local_persist   coordinator stored the write, sent nothing yet
      coord.after_ack             per ack counted; hit 1 is its own write
      coord.before_reply          W acks counted, client not answered yet
      replica.before_ack          replica stored a StoreReq, not acked yet
      storage.mid_record          half a log record written (torn tail)
      storage.before_fsync        record written, not fsynced
  partition a,b,dev | c,d,dev2  split the network (list the devices too)
  heal                          remove the partition
  crash <node> | restart <node>
  drop <rate>                   lose this fraction of messages from now on
  run <duration>                let virtual time pass, e.g. run 500ms
  show                          every node's copy of each cart, and hints
  say <text>                    print narration
  help | quit
$r0 $r1 $r2 stand for alice's replicas, $o0 $o1 for the other nodes.
`
