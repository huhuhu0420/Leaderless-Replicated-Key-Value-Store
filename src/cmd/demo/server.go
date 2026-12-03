package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"

	"dynamo/core"
)

//go:embed viewer.html
var viewer []byte

// The cluster setups the page can switch between.
const (
	modeScript = "script" // the demo script, sloppy quorum (R=1, W=2)
	modeStrict = "strict" // the same script with strict quorums (R=2, W=2)
	modeBasic  = "basic"  // N=3, R=2, W=2, strict; no script, for free play
)

// server drives one world from the browser. The simulation is single
// threaded and every command runs to completion (a Shopper waits for its
// reply, at most the client timeout), so one mutex around the world is all
// the synchronization needed: requests simply take turns.
//
// Every input that adds steps is logged. Because the simulation is
// deterministic, replaying a prefix of that log on a fresh cluster rebuilds
// exactly the state of any earlier step; that is how the page goes back to
// an earlier step and carries on from there (rewind).
type server struct {
	mu   sync.Mutex
	seed int64
	mode string
	cfg  core.Config // basic mode's settings
	w    *world
	text bytes.Buffer // terminal output of the commands, e.g. help, where
	next int          // next script line for /step
	// off is set once a typed command changes the cluster: from then on the
	// script's narration may not match what is on screen, until /rejoin.
	off bool

	base int     // steps recorded by reset itself (the devices)
	log  []input // what produced every step after base, in order
}

// input is one request that added steps; end is the step count after it.
type input struct {
	step bool   // a script step (/step), else a typed command
	line string // the typed command
	end  int
}

func newServer(seed int64) *server {
	s := &server{seed: seed, cfg: basicConfig()}
	s.reset(modeScript)
	return s
}

func (s *server) scripted() bool { return s.mode != modeBasic }
func (s *server) strict() bool   { return s.mode != modeScript }

// reset starts over on a fresh cluster in mode, with the script's two
// devices. In basic mode the script is not available.
func (s *server) reset(mode string) {
	s.mode = mode
	s.text.Reset()
	if s.scripted() {
		s.w = setup(s.strict(), s.seed, &s.text)
	} else {
		s.w = setupConfig(s.cfg, s.seed, &s.text)
	}
	s.w.record = true
	s.next = 0
	s.off = false
	for s.next < len(script) && !strings.HasPrefix(script[s.next], "scene ") {
		s.w.exec(script[s.next])
		s.next++
	}
	if !s.scripted() {
		s.next = len(script)
	}
	s.base = len(s.w.frames)
	s.log = nil
	s.text.Reset()
}

// response is what every endpoint returns: the steps recorded by this
// request, plus enough to redraw the whole page.
type response struct {
	Mode     string     `json:"mode"`     // modeScript, modeStrict or modeBasic
	Scripted bool       `json:"scripted"` // the mode has a script
	Total    int        `json:"total"`    // steps recorded so far
	Frames   []Snapshot `json:"frames"`   // new steps, or all of them if Replace
	Replace  bool       `json:"replace"`  // Frames is the whole history (after a rewind)
	Error    string     `json:"error,omitempty"`
	Text     string     `json:"text,omitempty"` // terminal output, e.g. help
	UpNext   string     `json:"upNext"`         // what the next /step will do, "" at the end
	Off      bool       `json:"offScript"`      // the cluster was changed outside the script
	Scene    string     `json:"scene"`          // script progress, e.g. "2 / 6"
	Scenes   int        `json:"scenes"`         // scenes in the script, 0 without one
	Config   settings   `json:"config"`         // the cluster's settings
}

// settings is the part of the configuration the page shows and can change.
type settings struct {
	N, R, W int
	Sloppy  bool
	Repair  bool // read repair on
	Seed    int64
}

func (s *server) reply(from int, err error) response {
	r := response{
		Mode:     s.mode,
		Scripted: s.scripted(),
		Total:    len(s.w.frames),
		Frames:   append([]Snapshot{}, s.w.frames[from:]...),
		Replace:  from == 0,
		Text:     strings.TrimRight(s.text.String(), "\n"),
		UpNext:   s.upNext(),
		Scene:    s.progress(),
		Scenes:   s.sceneCount(),
		Off:      s.off,
		Config: settings{
			N: s.w.c.Cfg.N, R: s.w.c.Cfg.R, W: s.w.c.Cfg.W,
			Sloppy: s.w.c.Cfg.Sloppy, Repair: !s.w.c.Cfg.NoReadRepair, Seed: s.seed,
		},
	}
	if err != nil {
		r.Error = err.Error()
	}
	s.text.Reset()
	return r
}

// active returns line without its mode prefix, and whether it applies in
// the current mode ("sloppy: ..." lines only with sloppy quorum, and so on).
func (s *server) active(line string) (string, bool) {
	if rest, ok := strings.CutPrefix(line, "sloppy:"); ok {
		return strings.TrimSpace(rest), !s.strict()
	}
	if rest, ok := strings.CutPrefix(line, "strict:"); ok {
		return strings.TrimSpace(rest), s.strict()
	}
	return line, true
}

// records reports whether running line adds a step: everything except
// blank lines, comments, lines for the other mode, and the commands that
// change nothing.
func (s *server) records(line string) bool {
	line, ok := s.active(strings.TrimSpace(line))
	if !ok || line == "" || strings.HasPrefix(line, "#") {
		return false
	}
	cmd, _, _ := strings.Cut(line, " ")
	return cmd != "show" && cmd != "help" && cmd != "where"
}

func (s *server) isSay(line string) bool {
	line, ok := s.active(strings.TrimSpace(line))
	return ok && strings.HasPrefix(line, "say ")
}

// upNext describes the step the next /step will record.
func (s *server) upNext() string {
	for i := s.next; i < len(script); i++ {
		if !s.records(script[i]) {
			continue
		}
		line, _ := s.active(script[i])
		if t, ok := strings.CutPrefix(line, "scene "); ok {
			num, title, _ := strings.Cut(t, " ")
			return "scene " + num + " · " + title
		}
		if t, ok := strings.CutPrefix(line, "say "); ok {
			if len(t) > 60 {
				t = t[:57] + "..."
			}
			return "narration: " + t
		}
		for k, v := range s.w.vars {
			line = strings.ReplaceAll(line, k, v)
		}
		return line
	}
	return ""
}

// sceneCount is the number of scenes in the script, or 0 in basic mode.
func (s *server) sceneCount() int {
	if !s.scripted() {
		return 0
	}
	n := 0
	for _, l := range script {
		if strings.HasPrefix(l, "scene ") {
			n++
		}
	}
	return n
}

// progress is the scene being played out of all scenes, e.g. "2 / 6", or
// "" before the first scene.
func (s *server) progress() string {
	if s.w.scene == 0 {
		return ""
	}
	total := 0
	for _, l := range script {
		if strings.HasPrefix(l, "scene ") {
			total++
		}
	}
	return fmt.Sprintf("%d / %d", s.w.scene, total)
}

// rewind goes back to step at (0-based): it rebuilds the cluster and
// replays the logged inputs up to that step, so everything after it is
// dropped and the next input continues from there. It reports whether it
// did anything. A step in the middle of an input that made several steps
// (only the initial devices) rewinds to the start of that input.
func (s *server) rewind(at int) bool {
	if at < 0 || at >= len(s.w.frames)-1 {
		return false // the latest step: nothing to drop
	}
	keep := 0
	for keep < len(s.log) && s.log[keep].end <= at+1 {
		keep++
	}
	inputs := s.log[:keep]
	s.reset(s.mode)
	for _, in := range inputs {
		if in.step {
			s.step()
		} else {
			s.exec(in.line)
		}
	}
	s.text.Reset()
	return true
}

// exec runs one typed command.
func (s *server) exec(line string) response {
	from := len(s.w.frames)
	err := s.w.exec(line)
	if len(s.w.frames) > from {
		s.off = true // only commands that change something record a step
	}
	if err == nil && len(s.w.frames) == from && strings.TrimSpace(line) != "" && s.text.Len() == 0 {
		// Commands that change nothing (help, where, show) record no step;
		// show the current state anyway so the reply is never empty.
		snap := s.w.snapshot()
		snap.Command = strings.TrimSpace(line)
		s.w.frames = append(s.w.frames, snap)
	}
	if len(s.w.frames) > from {
		s.log = append(s.log, input{line: line, end: len(s.w.frames)})
		if !isTextCommand(line) {
			s.text.Reset() // the step itself shows the outcome
		}
	}
	return s.reply(from, err)
}

// isTextCommand reports whether line is a command whose answer is text
// (help, where, show) rather than a change to the cluster.
func isTextCommand(line string) bool {
	cmd, _, _ := strings.Cut(strings.TrimSpace(line), " ")
	return cmd == "help" || cmd == "where" || cmd == "show"
}

// step runs the script until it has recorded exactly one more step, so
// the presenter can talk through the story one click at a time. Lines that
// record nothing (show, the other mode's lines) are passed over, and say
// lines right after a narration step are run too: they belong to that same
// step, and the browser must not be left holding half of it.
func (s *server) step() response {
	from := len(s.w.frames)
	if !s.scripted() {
		return s.reply(from, fmt.Errorf("basic mode has no script; switch to Script · sloppy or Script · strict to use Next"))
	}
	for s.next < len(script) && len(s.w.frames) == from {
		if err := s.runLine(); err != nil {
			return s.reply(from, err)
		}
	}
	if len(s.w.frames) == from {
		return s.reply(from, fmt.Errorf("the script is over; reset to play it again"))
	}
	if last := s.w.frames[len(s.w.frames)-1]; last.Command == "" && len(last.Narration) > 0 {
		// A narration step: take in every say line that will merge into it,
		// looking past lines that record nothing (e.g. the other mode's).
		for {
			j := s.next
			for j < len(script) && !s.records(script[j]) {
				j++
			}
			if j == len(script) || !s.isSay(script[j]) {
				break
			}
			for s.next <= j {
				if err := s.runLine(); err != nil {
					return s.reply(from, err)
				}
			}
		}
	}
	s.log = append(s.log, input{step: true, end: len(s.w.frames)})
	s.text.Reset() // the terminal rendering of script lines is not shown
	return s.reply(from, nil)
}

func (s *server) runLine() error {
	line := script[s.next]
	s.next++
	if err := s.w.exec(line); err != nil {
		return fmt.Errorf("script line %d %q: %w", s.next, line, err)
	}
	return nil
}

// rejoin throws away everything typed since the script started: it builds
// a fresh cluster in the same mode and replays the script, silently, up to
// where it had got. The simulation is deterministic, so the result is
// exactly the state the script alone would have produced, and the
// narration fits again. The history becomes the script's own steps.
func (s *server) rejoin() response {
	pos := s.next
	s.reset(s.mode)
	for s.next < pos {
		if r := s.step(); r.Error != "" {
			return s.reply(0, fmt.Errorf("%s", r.Error))
		}
	}
	s.text.Reset()
	return s.reply(0, nil)
}

func (s *server) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(viewer)
	})
	mux.HandleFunc("GET /state", s.locked(func(*http.Request) (response, error) {
		return s.reply(0, nil), nil
	}))
	// /exec and /step take an optional "at": the step the page is showing.
	// If it is not the latest, the steps after it are dropped first.
	mux.HandleFunc("POST /exec", s.locked(func(r *http.Request) (response, error) {
		var body struct {
			Line string
			At   *int
		}
		if err := decode(r, &body); err != nil {
			return response{}, err
		}
		return s.afterRewind(body.At, func() response { return s.exec(body.Line) }), nil
	}))
	mux.HandleFunc("POST /step", s.locked(func(r *http.Request) (response, error) {
		var body struct{ At *int }
		if err := decode(r, &body); err != nil {
			return response{}, err
		}
		return s.afterRewind(body.At, s.step), nil
	}))
	mux.HandleFunc("POST /rejoin", s.locked(func(*http.Request) (response, error) {
		return s.rejoin(), nil
	}))
	// /reset starts over in a mode. For basic mode it also takes settings;
	// any left out keep their current value. Invalid settings change nothing.
	mux.HandleFunc("POST /reset", s.locked(func(r *http.Request) (response, error) {
		var body struct {
			Mode           string
			N, R, W        *int
			Sloppy, Repair *bool
			Seed           *int64
		}
		if err := decode(r, &body); err != nil {
			return response{}, err
		}
		switch body.Mode {
		case modeScript, modeStrict, modeBasic:
		case "":
			body.Mode = s.mode
		default:
			return response{}, fmt.Errorf("unknown mode %q", body.Mode)
		}
		cfg, seed := s.cfg, s.seed
		for _, f := range []struct {
			dst *int
			src *int
		}{{&cfg.N, body.N}, {&cfg.R, body.R}, {&cfg.W, body.W}} {
			if f.src != nil {
				*f.dst = *f.src
			}
		}
		if body.Sloppy != nil {
			cfg.Sloppy = *body.Sloppy
		}
		if body.Repair != nil {
			cfg.NoReadRepair = !*body.Repair
		}
		if body.Seed != nil {
			seed = *body.Seed
		}
		if err := cfg.Validate(); err != nil {
			return s.reply(len(s.w.frames), fmt.Errorf("settings not applied: %w", err)), nil
		}
		s.cfg, s.seed = cfg, seed
		s.reset(body.Mode)
		return s.reply(0, nil), nil
	}))
	return mux
}

// afterRewind rewinds to *at if given and then runs do. After a rewind the
// reply carries the whole history, since the page's later steps are gone.
func (s *server) afterRewind(at *int, do func() response) response {
	if at == nil || !s.rewind(*at) {
		return do()
	}
	r := do()
	full := s.reply(0, nil)
	full.Error, full.Text = r.Error, r.Text
	return full
}

// locked runs h with the world to itself and writes its JSON reply.
func (s *server) locked(h func(*http.Request) (response, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		resp, err := h(r)
		s.mu.Unlock()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}
}

func decode(r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(nil, r.Body, 4096)
	if err := json.NewDecoder(r.Body).Decode(v); err != nil {
		return fmt.Errorf("bad request body: %w", err)
	}
	return nil
}

// serve listens on addr. A bare port (":8080") binds to localhost only:
// anyone who can reach the page can run commands on the cluster.
func serve(addr string, seed int64) error {
	if strings.HasPrefix(addr, ":") {
		addr = "127.0.0.1" + addr
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	fmt.Printf("demo running at http://%s/  (Ctrl-C to stop)\n", ln.Addr())
	return http.Serve(ln, newServer(seed).handler())
}
