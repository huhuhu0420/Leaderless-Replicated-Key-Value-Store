// Command demo is the presentation: a shopping cart on the store, running on
// the simulated network so that partitions and crashes can be shown live and
// every node's copy can be printed.
//
//	go run ./cmd/demo            # the whole script
//	go run ./cmd/demo -step      # pause before each scene
//	go run ./cmd/demo -strict    # the same script with strict quorums
//	go run ./cmd/demo -scene 5   # just scene 5 (earlier scenes run silently)
//	go run ./cmd/demo -i         # type commands yourself (try: help)
//	go run ./cmd/demo -serve :8080     # live view in the browser
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"dynamo/core"
	"dynamo/harness"
	"dynamo/simnet"
)

func main() {
	var (
		interactive = flag.Bool("i", false, "type commands instead of running the script")
		step        = flag.Bool("step", false, "wait for Enter before each scene")
		strict      = flag.Bool("strict", false, "strict quorum (R=2, W=2, no sloppy quorum)")
		seed        = flag.Int64("seed", 1, "simulation seed")
		scene       = flag.Int("scene", 0, "show only this scene")
		color       = flag.Bool("color", true, "use ANSI colors")
		serveAddr   = flag.String("serve", "", "serve the live web view on this address, e.g. :8080")
	)
	flag.Parse()

	if *serveAddr != "" {
		if err := serve(*serveAddr, *seed); err != nil {
			fmt.Fprintln(os.Stderr, "demo:", err)
			os.Exit(1)
		}
		return
	}

	w := setup(*strict, *seed, os.Stdout)
	w.color = *color
	w.step = *step
	w.only = *scene
	if w.only > 0 {
		w.out = io.Discard // until the requested scene starts
	}
	w.in = bufio.NewReader(os.Stdin)

	if *interactive {
		repl(w)
		return
	}
	w.echo = true
	if err := runScript(w, script); err != nil {
		fmt.Fprintln(os.Stderr, "demo:", err)
		os.Exit(1)
	}
}

// demoConfig is the script's cluster: five nodes, N = 3. The default quorums
// let both sides of the scripted partition read and write; strict shows the
// side with a single replica becoming unavailable.
func demoConfig(strict bool) core.Config {
	cfg := basicConfig()
	cfg.R, cfg.Sloppy = 1, true
	if strict {
		cfg.R, cfg.Sloppy = 2, false
	}
	return cfg
}

// basicConfig is the starting point for free play: five nodes, N = 3,
// R = W = 2, strict quorum, read repair on.
func basicConfig() core.Config {
	return core.Config{
		Nodes:   []core.NodeID{"n1", "n2", "n3", "n4", "n5"},
		N:       3,
		R:       2,
		W:       2,
		Timeout: 100 * time.Millisecond,
	}
}

func setup(strict bool, seed int64, out io.Writer) *world {
	return setupConfig(demoConfig(strict), seed, out)
}

// setupConfig builds a cluster with cfg, which must be valid.
func setupConfig(cfg core.Config, seed int64, out io.Writer) *world {
	faults := simnet.Faults{MinDelay: time.Millisecond, MaxDelay: 10 * time.Millisecond}
	c := harness.NewCluster(cfg, seed)
	c.Net.SetFaults(faults)
	return newWorld(c, cfg.Sloppy, faults, out)
}

func runScript(w *world, lines []string) error {
	for i, line := range lines {
		if err := w.exec(line); err != nil {
			return fmt.Errorf("script line %d %q: %w", i+1, line, err)
		}
	}
	return nil
}

// repl reads commands from stdin. Mistakes are reported and the loop goes on.
func repl(w *world) {
	for _, line := range script[:2] { // the two devices
		w.exec(line)
	}
	fmt.Fprint(w.out, helpText)
	for {
		fmt.Fprint(w.out, "> ")
		line, err := w.in.ReadString('\n')
		line = strings.TrimSpace(line)
		if line == "quit" || line == "exit" || (err != nil && line == "") {
			return
		}
		if err := w.exec(line); err != nil {
			fmt.Fprintln(w.out, " ", err)
		}
	}
}
