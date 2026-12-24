package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/agentb"
	"github.com/evolutionnn/abp-agent-protocol/agents/chatdemo"
	"github.com/evolutionnn/abp-agent-protocol/agents/demolog"
)

// RunOptions are what the UI sends to start a session: the conversation
// (chatdemo.Options) plus agent B's settings.
type RunOptions struct {
	chatdemo.Options
	ModelB     string `json:"model_b"`
	PersonaB   string `json:"persona_b"`
	MaxTokensB int    `json:"max_tokens_b"`
	Codec      string `json:"codec"` // always msgpack: the UI does not offer JSON
}

func (o *RunOptions) check() error {
	if o.ModelA == "" || o.ModelB == "" {
		return errors.New("choose a model for both agents")
	}
	// The demo shows ABP as it is meant to run: MessagePack, in English
	// (models this small write poor Turkish).
	o.Codec = "msgpack"
	o.Lang = "en"
	if o.MaxRounds <= 0 {
		o.MaxRounds = chatdemo.DefaultMaxRounds
	}
	o.MaxRounds = min(o.MaxRounds, 12)
	o.Interrupt = max(o.Interrupt, 0)
	o.File = min(max(o.File, 0), 16<<20)
	if o.MaxTokensA <= 0 {
		o.MaxTokensA = 80
	}
	return nil
}

// Event kinds demo-web adds to chatdemo's.
const (
	KindSession   = "session"   // Info: the options, the session id
	KindProcess   = "process"   // Agent, Info: pid, addr
	KindConnected = "connected" // Info: the peer's HELLO, skills, PING
	KindEnd       = "end"       // Info: error, if any
)

// session is one run. Its events are kept, so a browser that connects late
// or reconnects gets them all, in order.
type session struct {
	id     string
	start  time.Time
	cancel context.CancelFunc

	mu     sync.Mutex
	events [][]byte // JSON, in order; an event's SSE id is its index + 1
	notify map[chan struct{}]struct{}
	done   bool
}

func (s *session) emit(e chatdemo.Event) {
	if e.At.IsZero() {
		e.At = time.Now()
	}
	e.T = float64(e.At.Sub(s.start).Microseconds()) / 1000
	b, err := json.Marshal(e)
	if err != nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, b)
	s.wakeLocked()
}

func (s *session) finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = true
	s.wakeLocked()
}

func (s *session) wakeLocked() {
	for ch := range s.notify {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

// server holds the current session; there is at most one at a time.
type server struct {
	ollama, logDir, exe string

	mu       sync.Mutex
	sessions map[string]*session
	running  *session
}

func (s *server) create(w http.ResponseWriter, r *http.Request) {
	var o RunOptions
	if err := json.NewDecoder(r.Body).Decode(&o); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := o.check(); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.mu.Lock()
	if s.running != nil {
		s.mu.Unlock()
		writeJSON(w, http.StatusConflict, map[string]string{"error": "a session is already running"})
		return
	}
	var idb [6]byte
	rand.Read(idb[:])
	ctx, cancel := context.WithCancel(context.Background())
	sess := &session{id: hex.EncodeToString(idb[:]), start: time.Now(), cancel: cancel, notify: map[chan struct{}]struct{}{}}
	if s.sessions == nil {
		s.sessions = map[string]*session{}
	}
	s.sessions = map[string]*session{sess.id: sess} // keep only the latest
	s.running = sess
	s.mu.Unlock()

	go func() {
		defer func() {
			s.mu.Lock()
			s.running = nil
			s.mu.Unlock()
			sess.finish()
		}()
		err := s.run(ctx, sess, o)
		end := chatdemo.Event{Kind: KindEnd, Info: map[string]any{}}
		switch {
		case err != nil && ctx.Err() != nil:
			end.Info["stopped"] = true
		case err != nil:
			end.Info["error"] = err.Error()
		}
		sess.emit(end)
	}()
	writeJSON(w, http.StatusCreated, map[string]string{"id": sess.id})
}

func (s *server) lookup(id string) *session {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions[id]
}

func (s *server) stop(w http.ResponseWriter, r *http.Request) {
	sess := s.lookup(r.PathValue("id"))
	if sess == nil {
		http.NotFound(w, r)
		return
	}
	sess.cancel()
	w.WriteHeader(http.StatusNoContent)
}

func (s *server) stopAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running != nil {
		s.running.cancel()
	}
}

// events streams a session's events as Server-Sent Events. A reconnecting
// browser sends Last-Event-ID and gets only what it missed; once the
// session is over and fully sent, the answer is 204, which tells
// EventSource to stop reconnecting.
func (s *server) events(w http.ResponseWriter, r *http.Request) {
	sess := s.lookup(r.PathValue("id"))
	if sess == nil {
		http.NotFound(w, r)
		return
	}
	next, _ := strconv.Atoi(r.Header.Get("Last-Event-ID"))
	sess.mu.Lock()
	if sess.done && next >= len(sess.events) {
		sess.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
		return
	}
	ch := make(chan struct{}, 1)
	sess.notify[ch] = struct{}{}
	sess.mu.Unlock()
	defer func() {
		sess.mu.Lock()
		delete(sess.notify, ch)
		sess.mu.Unlock()
	}()

	fl, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	for {
		sess.mu.Lock()
		batch := sess.events[next:]
		done := sess.done
		sess.mu.Unlock()
		for _, b := range batch {
			next++
			fmt.Fprintf(w, "id: %d\ndata: %s\n\n", next, b)
		}
		if done && len(batch) == 0 {
			fmt.Fprint(w, "event: eof\ndata: {}\n\n")
			if fl != nil {
				fl.Flush()
			}
			return
		}
		if fl != nil {
			fl.Flush()
		}
		select {
		case <-ch:
		case <-r.Context().Done():
			return
		}
	}
}

// run is one session: start agent B, connect to it as agent A, hold the
// conversation, and stop agent B.
func (s *server) run(ctx context.Context, sess *session, o RunOptions) error {
	sess.emit(chatdemo.Event{Kind: KindSession, Info: map[string]any{"id": sess.id, "options": o}})
	trace, err := demolog.Open(s.logDir, demolog.TraceFile, "agent-a")
	if err != nil {
		return err
	}
	defer trace.Close()
	trace.Start(fmt.Sprintf("demo-web session %s: %s talks with %s", sess.id, o.ModelA, o.ModelB))

	// Agent B: a separate process.
	cctx, stopChild := context.WithCancel(ctx)
	defer stopChild()
	cmd := command(cctx, s.exe, childArgs(o, s.ollama, s.logDir))
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	stderr, _ := cmd.StderrPipe()
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("starting agent B: %w", err)
	}
	defer func() {
		stdin.Close() // agent B stops when its stdin closes
		cmd.Wait()
	}()
	sess.emit(chatdemo.Event{Kind: KindProcess, Agent: "agent-a", Info: map[string]any{"pid": os.Getpid(), "role": "client, this web server"}})
	sess.emit(chatdemo.Event{Kind: chatdemo.KindLog, Agent: "agent-a", Text: fmt.Sprintf("started agent B as process %d", cmd.Process.Pid)})

	ready := make(chan string, 1)
	failed := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 64<<10), 4<<20)
		for sc.Scan() {
			var we wireEvent
			if json.Unmarshal(sc.Bytes(), &we) != nil {
				continue
			}
			e := we.Event
			e.At = time.Unix(0, we.AtNS)
			switch e.Kind {
			case KindReady:
				pid := e.Info["pid"]
				sess.emit(chatdemo.Event{Kind: KindProcess, At: e.At, Agent: "agent-b", Info: map[string]any{"pid": pid, "addr": e.Text, "role": "server, separate process"}})
				ready <- e.Text
				continue
			case chatdemo.KindError:
				select {
				case failed <- e.Text:
				default:
				}
			}
			sess.emit(e)
		}
		select {
		case failed <- "agent B exited":
		default:
		}
	}()
	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			sess.emit(chatdemo.Event{Kind: chatdemo.KindLog, Agent: "agent-b", Text: sc.Text()})
		}
	}()

	var addr string
	select {
	case addr = <-ready:
	case msg := <-failed:
		return errors.New("agent B did not start: " + msg)
	case <-time.After(2 * time.Minute):
		return errors.New("agent B did not start within 2 minutes")
	case <-ctx.Done():
		return ctx.Err()
	}

	// Agent A: this process.
	cd, _ := agentb.ParseCodec(o.Codec)
	cfg := abp.BenchConfig("agent-a", cd)
	cfg.Trace = func(e abp.TraceEvent) {
		trace.Trace(e)
		sess.emit(chatdemo.FrameEvent("agent-a", e))
	}
	c, err := abp.Dial(ctx, addr, cfg)
	if err != nil {
		return fmt.Errorf("connecting to agent B at %s: %w", addr, err)
	}
	defer c.Close()
	hctx, hcancel := context.WithTimeout(ctx, 5*time.Second)
	hello, err := c.PeerHello(hctx)
	hcancel()
	if err != nil {
		return fmt.Errorf("no ABP HELLO from %s within 5 s: is something else listening there? (%w)", addr, err)
	}
	caps, err := c.PeerCapabilities(ctx)
	if err != nil {
		return err
	}
	skills := make([]map[string]string, len(caps))
	for i, sk := range caps {
		skills[i] = map[string]string{"name": sk.Name, "desc": sk.Desc}
	}
	info := map[string]any{
		"addr": addr, "agent": hello.AgentID, "codec": hello.Codec.String(),
		"max_frame": hello.MaxFrameSize, "stream_window": hello.StreamWindow,
		"conn_window": hello.ConnWindow, "max_streams": hello.MaxStreams, "skills": skills,
	}
	if rtt, err := c.Ping(ctx); err == nil {
		info["ping_ms"] = float64(rtt.Microseconds()) / 1000
	}
	sess.emit(chatdemo.Event{Kind: KindConnected, Info: info})

	co := o.Options
	co.Ollama = s.ollama
	co.LogDir = s.logDir
	return chatdemo.Run(ctx, c, co, sess.emit)
}
