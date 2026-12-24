// Package chatdemo runs the language-model demo as an agent: agent A (a
// model run locally through Ollama) works on a task by talking with agent B
// (a model behind agent B's chat skill). Agent A decides for itself when to
// ask agent B for a file and when its task is done; a safety limit on rounds
// and time ends the conversation if it does not.
//
// Every reply of agent B streams over ABP, one TASK_UPDATE per chunk its
// model generates; the file comes over ABP too, on its own low-priority
// stream, while the conversation goes on.
//
// Run reports everything as Events, so the same conversation drives the
// terminal (agent-a -llm) and the web UI (demo-web).
package chatdemo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/agentb"
	"github.com/evolutionnn/abp-agent-protocol/agents/demolog"
	"github.com/evolutionnn/abp-agent-protocol/agents/llm"
	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Options configure one conversation.
type Options struct {
	ModelA string `json:"model_a"` // agent A's Ollama model; it also makes agent A's decisions
	Ollama string `json:"-"`       // Ollama base URL
	Task   string `json:"task"`    // what agent A sets out to do
	Lang   string `json:"lang"`    // "en" or "tr"
	// MaxRounds and MaxTime are the safety limit: the conversation ends
	// there if agent A has not ended it. Defaults: 6 rounds, 3 minutes.
	MaxRounds int           `json:"max_rounds"`
	MaxTime   time.Duration `json:"-"`
	// Interrupt makes agent A cancel the first reply of agent B that runs
	// past this many chunks; 0 = never.
	Interrupt int `json:"interrupt"`
	// File is the size of the connection log agent A may ask agent B for;
	// 0 = there is no file to ask for.
	File       int    `json:"file"`
	MaxTokensA int    `json:"max_tokens"` // longest turn of agent A
	LogDir     string `json:"-"`          // append the conversation to <dir>/conversation.md; "" = off
}

// Defaults for the safety limit.
const (
	DefaultMaxRounds = 6
	DefaultMaxTime   = 3 * time.Minute
)

// Event kinds.
const (
	KindStart     = "start"      // Model (A), Text (B's model), Topic (the task), Info: limits
	KindTurnStart = "turn_start" // Agent, Turn, Model; Stream for B; Info.final for agent A's closing note
	KindToken     = "token"      // Agent, Turn, Text
	KindCancel    = "cancel"     // Turn, Stream, Stats.Chunks so far
	KindTurnEnd   = "turn_end"   // Agent, Turn, Text (the whole turn), Stats
	KindDecision  = "decision"   // Agent A decided: Text is the action, Info: question, reason, options
	KindFile      = "file"       // the file transfer: Stream, Bytes so far, Total; Done at the end, Text an error
	KindAttach    = "attach"     // the file reached agent A's context: Text the name, Info: lines, bytes
	KindLimit     = "limit"      // the safety limit ended the conversation: Text "rounds" or "time"
	KindDone      = "done"       // Stats: totals; Info: ended_by, reason
	KindLog       = "log"        // Agent, Text
	KindFrame     = "frame"      // Frame (sent by the transport, not by Run)
	KindError     = "error"      // Text
)

// Event is one thing that happened in the demo. Fields not used by its Kind
// are left empty.
type Event struct {
	Kind   string     `json:"kind"`
	At     time.Time  `json:"-"`
	T      float64    `json:"t"`               // ms since the session started; set by the consumer
	Agent  string     `json:"agent,omitempty"` // "A", "B", or "agent-a"/"agent-b" for logs and frames
	Turn   int        `json:"turn,omitempty"`
	Model  string     `json:"model,omitempty"`
	Topic  string     `json:"topic,omitempty"`
	Stream uint32     `json:"stream,omitempty"`
	Text   string     `json:"text,omitempty"`
	Bytes  int        `json:"bytes,omitempty"`
	Total  int        `json:"total,omitempty"`
	Done   bool       `json:"done,omitempty"`
	Stats  *TurnStats `json:"stats,omitempty"`
	Frame  *Frame     `json:"frame,omitempty"`
	// Info carries free-form details (decisions, attachments, and the
	// transport's own kinds in demo-web).
	Info map[string]any `json:"info,omitempty"`
}

// TurnStats describe how one turn travelled.
type TurnStats struct {
	Stream    uint32  `json:"stream,omitempty"`
	Chunks    int     `json:"chunks"`
	FirstMS   float64 `json:"first_ms"`   // until the first chunk
	TotalMS   float64 `json:"total_ms"`   // until the last
	MaxGapMS  float64 `json:"max_gap_ms"` // longest wait between two chunks
	Cancelled bool    `json:"cancelled,omitempty"`
	// CancelRTTMS is the time from sending CANCEL to agent B's CANCELLED.
	CancelRTTMS float64 `json:"cancel_rtt_ms,omitempty"`
	Tasks       int     `json:"tasks,omitempty"` // KindDone only: chat tasks sent
}

// Frame is one ABP frame, as abp.TraceEvent reports it.
type Frame struct {
	Agent  string `json:"agent"` // which side traced it
	Sent   bool   `json:"sent"`
	Type   string `json:"type"`
	Stream uint32 `json:"stream"`
	Len    uint32 `json:"len"`
	Flags  string `json:"flags,omitempty"`
	Detail string `json:"detail,omitempty"`
}

// FrameEvent converts a trace event from agent ("agent-a" or "agent-b").
func FrameEvent(agent string, e abp.TraceEvent) Event {
	f := &Frame{Agent: agent, Sent: e.Sent, Type: e.Header.Type.String(), Stream: e.Header.StreamID, Len: e.Header.Length, Detail: e.Detail}
	if e.Header.Flags != 0 {
		f.Flags = e.Header.Flags.String()
	}
	return Event{Kind: KindFrame, At: e.Time, Agent: agent, Frame: f}
}

// kickoff starts agent A's side of the conversation. Agent B never sees it.
const kickoff = "Start the conversation: greet agent B in a few words and describe your problem."

// tailLines is how much of the log agent A reads: its model's context is
// small, and the incident is at the end.
const tailLines = 9

// ms converts a duration to float milliseconds.
func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// turn is one message of the conversation, as both agents saw it.
type turn struct {
	agent  string // "A" or "B"
	text   string
	attach string // for agent A only: the file, if it arrived after this turn
}

// session is one run of Run.
type session struct {
	ctx  context.Context
	c    *abp.Conn
	o    Options
	send func(Event)
	a    *llm.Client
	sys  string
	conv *demolog.Log

	turns       []turn
	file        *transfer
	interrupted bool
}

// Run holds the conversation on c, a connection to agent B, and reports it
// through emit, which must be safe to call from several goroutines.
func Run(ctx context.Context, c *abp.Conn, o Options, emit func(Event)) error {
	send := func(e Event) {
		if e.At.IsZero() {
			e.At = time.Now()
		}
		emit(e)
	}
	if o.Task == "" {
		o.Task = llm.DefaultTask
	}
	if o.MaxRounds <= 0 {
		o.MaxRounds = DefaultMaxRounds
	}
	if o.MaxTime <= 0 {
		o.MaxTime = DefaultMaxTime
	}
	if !hasSkill(ctx, c, llm.Skill) {
		return errors.New("agent B offers no chat skill: start it with -llm <model>")
	}
	if o.File > 0 && !hasSkill(ctx, c, "file") {
		send(Event{Kind: KindLog, Agent: "agent-a", Text: "agent B offers no file skill: agent A gets no file to ask for"})
		o.File = 0
	}
	bModel := PeerModel(ctx, c)
	s := &session{ctx: ctx, c: c, o: o, send: send,
		a:   &llm.Client{URL: o.Ollama, Model: o.ModelA, MaxTokens: o.MaxTokensA},
		sys: llm.WithLang(llm.AgentAPersona(o.Task), o.Lang)}
	send(Event{Kind: KindLog, Agent: "agent-a", Text: "loading " + o.ModelA})
	if err := s.a.Warm(ctx); err != nil {
		return err
	}
	conv, err := demolog.Open(o.LogDir, demolog.ConversationFile, "agent-a")
	if err != nil {
		return err
	}
	defer conv.Close()
	s.conv = conv
	conv.Raw(fmt.Sprintf("\n## %s\n\n**Task of agent A:** %s  \n**Agent A:** %s, local · **Agent B:** %s, over ABP\n\n",
		time.Now().Format("2006-01-02 15:04:05"), o.Task, o.ModelA, bModel))
	send(Event{Kind: KindStart, Model: o.ModelA, Text: bModel, Topic: o.Task,
		Info: map[string]any{"max_rounds": o.MaxRounds, "max_time_s": o.MaxTime.Seconds(), "file": o.File}})

	start := time.Now()
	total := TurnStats{}
	endedBy, reason := "", ""
	for round := 1; ; round++ {
		if round > o.MaxRounds {
			endedBy, reason = "limit", fmt.Sprintf("safety limit of %d rounds", o.MaxRounds)
			send(Event{Kind: KindLimit, Text: "rounds", Turn: round - 1, Info: map[string]any{"max_rounds": o.MaxRounds}})
			break
		}
		if time.Since(start) > o.MaxTime {
			endedBy, reason = "limit", fmt.Sprintf("safety limit of %v", o.MaxTime)
			send(Event{Kind: KindLimit, Text: "time", Turn: round - 1, Info: map[string]any{"max_time_s": o.MaxTime.Seconds()}})
			break
		}

		// Agent A decides whether to ask for the file, and reads it once
		// it has arrived.
		note := ""
		if o.File > 0 && s.file == nil && s.decideFile(round) {
			s.file = s.startFile()
			note = "You have just asked agent B for its " + agentb.LogFileName + "; it is downloading in the background. Mention that in a few words, and keep going with your task."
			if round == 1 {
				note = "You have just asked agent B for its " + agentb.LogFileName + "; it is downloading in the background. Greet agent B, describe your problem in one sentence, and mention that you asked for the log."
			}
		}
		if s.file != nil && !s.file.shown {
			if lines, size, ok := s.file.ready(); ok && len(s.turns) > 0 {
				s.file.shown, s.file.shownRound = true, round
				s.turns[len(s.turns)-1].attach = fmt.Sprintf("[%s arrived from agent B over ABP (%d bytes). Its last lines:\n%s]",
					agentb.LogFileName, size, strings.Join(lines, "\n"))
				send(Event{Kind: KindAttach, Turn: round, Text: agentb.LogFileName, Info: map[string]any{"lines": lines, "bytes": size}})
				conv.Raw(fmt.Sprintf("*Agent A received %s over ABP and read its last %d lines.*\n\n", agentb.LogFileName, len(lines)))
				note = "You now have the log. Tell agent B what its last lines show and ask what causes it."
			}
		}

		// Agent A speaks; agent B answers over ABP.
		if err := s.speakA(round, note, false); err != nil {
			return err
		}
		cut := 0
		if !s.interrupted {
			cut = o.Interrupt
		}
		reply, bs, err := s.askB(round, bModel, cut)
		total.Tasks++
		total.Chunks += bs.Chunks
		if err != nil {
			return err
		}
		if bs.Cancelled {
			s.interrupted = true
			reply += " … (you interrupted this answer because it was getting long)"
		}
		s.turns = append(s.turns, turn{agent: "B", text: reply})

		// Agent A decides whether its task is done.
		if s.canEnd(round) && !bs.Cancelled && s.judgeDone(round, reply) {
			endedBy, reason = "agent", "agent B proposed a concrete fix"
			if err := s.speakA(round+1, "Agent B has given you a fix. End the conversation: thank agent B in one sentence and say what you will change.", true); err != nil {
				return err
			}
			break
		}
	}
	if s.file != nil {
		s.file.wait(5 * time.Second)
	}
	by := map[string]string{"agent": "agent A", "limit": "the safety limit"}[endedBy]
	conv.Raw(fmt.Sprintf("*Ended by %s: %s.*\n\n", by, reason))
	send(Event{Kind: KindDone, Stats: &total, Text: conv.Path(), Info: map[string]any{"ended_by": endedBy, "reason": reason}})
	return nil
}

// canEnd says whether agent A may consider its task done after this
// round: once it has read the log and agent B has answered about it, or, if
// it never asked for one, from the second round on.
func (s *session) canEnd(round int) bool {
	if s.file != nil {
		return s.file.shown && round >= s.file.shownRound
	}
	return round >= 2
}

// historyA is the conversation as agent A's model sees it: its own turns
// are "assistant", agent B's are "user", and a file that arrived is part of
// the message before it. note, if set, is added to the last message for
// this turn only.
func (s *session) historyA(note string) []llm.Message {
	msgs := []llm.Message{{Role: "system", Content: s.sys}, {Role: "user", Content: kickoff}}
	for _, t := range s.turns {
		if t.agent == "A" {
			msgs = append(msgs, llm.Message{Role: "assistant", Content: t.text})
		} else {
			msgs = append(msgs, llm.Message{Role: "user", Content: t.text})
		}
		if t.attach != "" {
			last := &msgs[len(msgs)-1]
			last.Content += "\n\n" + t.attach
		}
	}
	if note != "" {
		last := &msgs[len(msgs)-1]
		if last.Role == "user" {
			last.Content += "\n\n(" + note + ")"
		} else {
			msgs = append(msgs, llm.Message{Role: "user", Content: "(" + note + ")"})
		}
	}
	return msgs
}

// historyB is the conversation as agent B's model sees it: agent A's turns
// are "user", its own "assistant". Agent B never sees agent A's notes or
// the file's contents, only what agent A says about them.
func (s *session) historyB() []llm.Message {
	msgs := make([]llm.Message, 0, len(s.turns))
	for _, t := range s.turns {
		role := "user"
		if t.agent == "B" {
			role = "assistant"
		}
		msgs = append(msgs, llm.Message{Role: role, Content: t.text})
	}
	return msgs
}

// transcript is the conversation as text, for agent A's decisions.
func (s *session) transcript() string {
	var b strings.Builder
	for _, t := range s.turns {
		fmt.Fprintf(&b, "%s: %s\n", t.agent, t.text)
		if t.attach != "" {
			b.WriteString(t.attach + "\n")
		}
	}
	if b.Len() == 0 {
		return "(nothing yet)"
	}
	return b.String()
}

// speakA has agent A's model say its turn. A final turn is agent A's
// closing note: it ends the conversation and is not sent to agent B.
func (s *session) speakA(round int, note string, final bool) error {
	var info map[string]any
	if final {
		info = map[string]any{"final": true}
	}
	s.send(Event{Kind: KindTurnStart, Agent: "A", Turn: round, Model: s.o.ModelA, Info: info})
	t0 := time.Now()
	var st TurnStats
	last := t0
	said, err := s.a.Chat(s.ctx, s.historyA(note), func(chunk string) error {
		now := time.Now()
		st.Chunks++
		if st.Chunks == 1 {
			st.FirstMS = ms(now.Sub(t0))
		} else if g := ms(now.Sub(last)); g > st.MaxGapMS {
			st.MaxGapMS = g
		}
		last = now
		s.send(Event{Kind: KindToken, Agent: "A", Turn: round, Text: chunk})
		return nil
	})
	if err != nil {
		return fmt.Errorf("agent A's model: %w", err)
	}
	said = strings.TrimSpace(said)
	st.TotalMS = ms(time.Since(t0))
	s.send(Event{Kind: KindTurnEnd, Agent: "A", Turn: round, Text: said, Stats: &st, Info: info})
	if final {
		s.conv.Raw(fmt.Sprintf("**Agent A** *(closing note, not sent)*: %s\n\n", said))
	} else {
		s.conv.Raw(fmt.Sprintf("**Agent A:** %s\n\n", said))
		s.turns = append(s.turns, turn{agent: "A", text: said})
	}
	return nil
}

// askB sends the conversation to agent B's chat skill and reports the reply
// as it streams in. With cut > 0, agent A cancels the task once the reply
// runs past that many chunks.
func (s *session) askB(round int, model string, cut int) (string, TurnStats, error) {
	t0 := time.Now()
	call, err := llm.Call(s.ctx, s.c, s.historyB(), abp.WithPriority(0))
	if err != nil {
		return "", TurnStats{}, err
	}
	st := TurnStats{Stream: call.StreamID()}
	s.send(Event{Kind: KindTurnStart, Agent: "B", Turn: round, Model: model, Stream: st.Stream})
	var (
		text      strings.Builder
		last      = t0
		cancelled time.Time
	)
	for {
		u, err := call.Recv()
		if err != nil {
			var se *abp.StreamError
			if !cancelled.IsZero() && errors.As(err, &se) {
				st.Cancelled = true
				st.CancelRTTMS = ms(time.Since(cancelled))
				st.TotalMS = ms(time.Since(t0))
				break
			}
			return text.String(), st, fmt.Errorf("chat with agent B: %w", err)
		}
		if !cancelled.IsZero() {
			continue // already in flight when the CANCEL left
		}
		now := time.Now()
		if len(u.Data) > 0 {
			st.Chunks++
			if st.Chunks == 1 {
				st.FirstMS = ms(now.Sub(t0))
			} else if g := ms(now.Sub(last)); g > st.MaxGapMS {
				st.MaxGapMS = g
			}
			last = now
			text.Write(u.Data)
			s.send(Event{Kind: KindToken, Agent: "B", Turn: round, Stream: st.Stream, Text: string(u.Data)})
		}
		if u.Final {
			st.TotalMS = ms(time.Since(t0))
			break
		}
		if cut > 0 && st.Chunks >= cut {
			cancelled = time.Now()
			s.send(Event{Kind: KindCancel, Turn: round, Stream: st.Stream, Stats: &TurnStats{Chunks: st.Chunks}})
			call.Cancel("agent A interrupts")
		}
	}
	reply := strings.TrimSpace(text.String())
	s.send(Event{Kind: KindTurnEnd, Agent: "B", Turn: round, Stream: st.Stream, Text: reply, Stats: &st})
	note := fmt.Sprintf("ABP stream %d, %d TASK_UPDATE frames, first token after %.0f ms, %.0f ms in total",
		st.Stream, st.Chunks, st.FirstMS, st.TotalMS)
	if st.Cancelled {
		s.conv.Raw(fmt.Sprintf("**Agent B:** %s … ✂ *(Agent A interrupted with CANCEL; %s)*\n\n", reply, note))
	} else {
		s.conv.Raw(fmt.Sprintf("**Agent B:** %s  \n<sub>%s</sub>\n\n", reply, note))
	}
	return reply, st, nil
}

// transfer is the file agent A asked for, downloading in the background.
type transfer struct {
	done       chan struct{}
	mu         sync.Mutex
	data       []byte
	err        error
	shown      bool // in agent A's context
	shownRound int
}

// startFile asks agent B for the log, at priority 7 on a stream of its own,
// and returns at once.
func (s *session) startFile() *transfer {
	tr := &transfer{done: make(chan struct{})}
	go func() {
		defer close(tr.done)
		call, err := s.c.Call(s.ctx, "file", frame.Params{Text: agentb.LogFileName, Size: uint32(s.o.File)}, nil, abp.WithPriority(7))
		if err != nil {
			tr.finish(nil, err)
			s.send(Event{Kind: KindFile, Total: s.o.File, Done: true, Text: err.Error()})
			return
		}
		var data []byte
		for {
			u, err := call.Recv()
			if err != nil {
				tr.finish(data, err)
				s.send(Event{Kind: KindFile, Stream: call.StreamID(), Bytes: len(data), Total: s.o.File, Done: true, Text: err.Error()})
				return
			}
			data = append(data, u.Data...)
			s.send(Event{Kind: KindFile, Stream: call.StreamID(), Bytes: len(data), Total: s.o.File, Done: u.Final})
			if u.Final {
				tr.finish(data, nil)
				return
			}
		}
	}()
	return tr
}

func (t *transfer) finish(data []byte, err error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.data, t.err = data, err
}

// ready returns the log's last lines once it has arrived whole.
func (t *transfer) ready() ([]string, int, bool) {
	select {
	case <-t.done:
	default:
		return nil, 0, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.err != nil {
		return nil, 0, false
	}
	lines := agentb.LogTail(t.data, tailLines)
	for i, l := range lines {
		if j := strings.IndexByte(l, ' '); j > 0 {
			lines[i] = l[j+1:] // drop the timestamp: agent A's context is small
		}
	}
	return lines, len(t.data), true
}

func (t *transfer) wait(d time.Duration) {
	select {
	case <-t.done:
	case <-time.After(d):
	}
}

// PeerModel returns agent B's model as its chat skill describes it, e.g.
// "qwen2.5:1.5b".
func PeerModel(ctx context.Context, c *abp.Conn) string {
	caps, _ := c.PeerCapabilities(ctx)
	for _, s := range caps {
		if s.Name != llm.Skill {
			continue
		}
		if i, j := strings.Index(s.Desc, "("), strings.Index(s.Desc, " via "); i >= 0 && j > i {
			return s.Desc[i+1 : j]
		}
	}
	return "its own model"
}

func hasSkill(ctx context.Context, c *abp.Conn, name string) bool {
	caps, err := c.PeerCapabilities(ctx)
	if err != nil {
		return false
	}
	for _, s := range caps {
		if s.Name == name {
			return true
		}
	}
	return false
}
