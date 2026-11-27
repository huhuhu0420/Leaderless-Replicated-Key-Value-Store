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
)

//go:embed viewer.html
var viewer []byte

// server drives one world from the browser. The simulation is single
// threaded and every command runs to completion (a Shopper waits for its
// reply, at most the client timeout), so one mutex around the world is all
// the synchronization needed: requests simply take turns.
type server struct {
	mu     sync.Mutex
	seed   int64
	strict bool
	w      *world
	text   bytes.Buffer // terminal output of the commands, e.g. help, where
	next   int          // next script line for /step
	// off is set once a typed command changes the cluster: from then on the
	// script's narration may not match what is on screen, until /rejoin.
	off bool
}

func newServer(seed int64) *server {
	s := &server{seed: seed}
	s.reset(false)
	return s
}

// reset starts over on a fresh cluster with the script's two devices.
func (s *server) reset(strict bool) {
	s.strict = strict
	s.text.Reset()
	s.w = setup(strict, s.seed, &s.text)
	s.w.record = true
	s.next = 0
	s.off = false
	for s.next < len(script) && !strings.HasPrefix(script[s.next], "scene ") {
		s.w.exec(script[s.next])
		s.next++
	}
	s.text.Reset()
}

// response is what every endpoint returns: the steps recorded by this
// request, plus enough to redraw the whole page.
type response struct {
	Mode   string     `json:"mode"`   // "sloppy" or "strict"
	Total  int        `json:"total"`  // steps recorded so far
	Frames []Snapshot `json:"frames"` // new steps (all of them for /state)
	Error  string     `json:"error,omitempty"`
	Text   string     `json:"text,omitempty"` // terminal output, e.g. help
	UpNext string     `json:"upNext"`         // what the next /step will do, "" at the end
	Off    bool       `json:"offScript"`      // the cluster was changed outside the script
	Scene  string     `json:"scene"`          // script progress, e.g. "2 / 6"
}

func (s *server) reply(from int, err error) response {
	r := response{
		Mode:   map[bool]string{false: "sloppy", true: "strict"}[s.strict],
		Total:  len(s.w.frames),
		Frames: append([]Snapshot{}, s.w.frames[from:]...),
		Text:   strings.TrimRight(s.text.String(), "\n"),
		UpNext: s.upNext(),
		Scene:  s.progress(),
		Off:    s.off,
	}
	if err != nil {
		r.Error = err.Error()
	}
	s.text.Reset()
	return r
}

// active returns line without its mode prefix, and whether it applies in
// the current mode ("sloppy: ..." lines only in sloppy mode, and so on).
func (s *server) active(line string) (string, bool) {
	if rest, ok := strings.CutPrefix(line, "sloppy:"); ok {
		return strings.TrimSpace(rest), !s.strict
	}
	if rest, ok := strings.CutPrefix(line, "strict:"); ok {
		return strings.TrimSpace(rest), s.strict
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
			return "scene " + num + " \u00b7 " + title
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
	return s.reply(from, err)
}

// step runs the script until it has recorded exactly one more step, so
// the presenter can talk through the story one click at a time. Lines that
// record nothing (show, the other mode's lines) are passed over, and say
// lines right after a narration step are run too: they belong to that same
// step, and the browser must not be left holding half of it.
func (s *server) step() response {
	from := len(s.w.frames)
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
	s.reset(s.strict)
	for s.next < pos {
		if err := s.runLine(); err != nil {
			return s.reply(0, err)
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
	mux.HandleFunc("POST /exec", s.locked(func(r *http.Request) (response, error) {
		var body struct{ Line string }
		if err := decode(r, &body); err != nil {
			return response{}, err
		}
		return s.exec(body.Line), nil
	}))
	mux.HandleFunc("POST /step", s.locked(func(*http.Request) (response, error) {
		return s.step(), nil
	}))
	mux.HandleFunc("POST /rejoin", s.locked(func(*http.Request) (response, error) {
		return s.rejoin(), nil
	}))
	mux.HandleFunc("POST /reset", s.locked(func(r *http.Request) (response, error) {
		var body struct{ Strict bool }
		if err := decode(r, &body); err != nil {
			return response{}, err
		}
		s.reset(body.Strict)
		return s.reply(0, nil), nil
	}))
	return mux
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
