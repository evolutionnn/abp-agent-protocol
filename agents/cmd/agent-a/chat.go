package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/abpskills"
	"github.com/evolutionnn/abp-agent-protocol/agents/demolog"
	"github.com/evolutionnn/abp-agent-protocol/agents/llm"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
)

// chatOpts configures the language-model demo (agent-a -llm).
type chatOpts struct {
	model, ollama, topic, lang string
	turns, interrupt, blob     int
	maxTokens                  int
	color                      bool
	logDir                     string
}

// bReply is what agent B said in one turn, and how it travelled.
type bReply struct {
	text      string
	stream    uint32
	chunks    int
	first     time.Duration // until the first token
	total     time.Duration
	cancelled bool // agent A interrupted it
}

// kickoff starts agent A's side of the conversation. Agent B never sees it.
const kickoff = "Start the conversation: greet the other agent in a few words and ask your first question about the topic."

// paint wraps s in an ANSI colour when colours are on.
func (o chatOpts) paint(code, s string) string {
	if !o.color {
		return s
	}
	return "\x1b[" + code + "m" + s + "\x1b[0m"
}

const (
	colA    = "1;36" // bold cyan
	colB    = "1;33" // bold yellow
	colMeta = "2"    // dim
	colCut  = "1;31" // bold red
)

// chatDemo has agent A's model (run locally through Ollama) and agent B's
// model (behind agent-b's chat skill) talk for o.turns rounds. Only agent
// B's side crosses the network, and it crosses it over ABP: one chat task
// per turn, one TASK_UPDATE per chunk the model generates.
func chatDemo(ctx context.Context, c *abp.Conn, o chatOpts) error {
	if !hasSkill(c, ctx, llm.Skill) {
		return errors.New("agent-b offers no chat skill: start it with -llm <model>")
	}
	a := &llm.Client{URL: o.ollama, Model: o.model, MaxTokens: o.maxTokens}
	system := llm.WithLang(llm.StudentPersona(o.topic), o.lang)
	// The conversation as agent A's model sees it: its own turns are
	// "assistant", agent B's are "user".
	hist := []llm.Message{{Role: "user", Content: kickoff}}
	if err := a.Warm(ctx); err != nil {
		return err
	}
	conv, err := demolog.Open(o.logDir, demolog.ConversationFile, "agent-a")
	if err != nil {
		return err
	}
	defer conv.Close()
	bModel := peerModel(ctx, c)
	conv.Raw(fmt.Sprintf("\n## %s\n\n**Topic:** %s  \n**Agent A:** %s, local · **Agent B:** %s, over ABP\n\n",
		time.Now().Format("2006-01-02 15:04:05"), o.topic, o.model, bModel))

	fmt.Println()
	fmt.Println("== 2. Two language models talk over ABP")
	say("topic: %s", o.topic)
	say("agent A: %s, runs here; agent B: its own model, reached only over ABP", o.model)

	totalChunks, tasks := 0, 0
	for turn := 1; turn <= o.turns; turn++ {
		fmt.Println()
		// Agent A speaks: its own model, locally.
		fmt.Print(o.paint(colA, "A ▸ ") + o.paint(colMeta, fmt.Sprintf("(%s, local) ", o.model)))
		said, err := a.Chat(ctx, append([]llm.Message{{Role: "system", Content: system}}, hist...), func(s string) error {
			fmt.Print(s)
			return nil
		})
		fmt.Println()
		if err != nil {
			return fmt.Errorf("agent A's model: %w", err)
		}
		hist = append(hist, llm.Message{Role: "assistant", Content: strings.TrimSpace(said)})
		conv.Raw(fmt.Sprintf("**Agent A:** %s\n\n", strings.TrimSpace(said)))

		// Agent B answers over ABP.
		cut := 0
		if turn == o.turns {
			cut = o.interrupt
		}
		r, err := askB(ctx, c, flip(hist[1:]), o, turn == 1 && o.blob > 0, cut)
		totalChunks += r.chunks
		tasks++
		if err != nil {
			return err
		}
		note := fmt.Sprintf("ABP stream %d, %d TASK_UPDATE frames, first token after %v, %v in total",
			r.stream, r.chunks, r.first.Round(time.Millisecond), r.total.Round(time.Millisecond))
		if r.cancelled {
			conv.Raw(fmt.Sprintf("**Agent B:** %s … ✂ *(Agent A interrupted with CANCEL; %s)*\n\n", r.text, note))
			break
		}
		conv.Raw(fmt.Sprintf("**Agent B:** %s  \n<sub>%s</sub>\n\n", r.text, note))
		hist = append(hist, llm.Message{Role: "user", Content: r.text})
	}
	if conv != nil {
		fmt.Printf("\nConversation logged to %s\n", conv.Path())
	}
	fmt.Println()
	say("done: %d chat tasks, %d TASK_UPDATE frames from agent B, all on one TCP connection", tasks, totalChunks)
	return nil
}

// askB sends the conversation (in B's view) to agent B's chat skill and
// prints the reply as it streams in. With blob set, a low-priority 1 MiB
// transfer runs on the same connection at the same time. With cut > 0,
// agent A cancels the task after that many chunks.
func askB(ctx context.Context, c *abp.Conn, msgs []llm.Message, o chatOpts, blob bool, cut int) (bReply, error) {
	blobDone := make(chan time.Duration, 1)
	t0 := time.Now()
	if blob {
		go func() {
			n := 0
			err := abpskills.Stream(ctx, c, "blob", skills.Params{Size: o.blob}, func(u skills.Update) error {
				n += len(u.Data)
				return nil
			}, abp.WithPriority(7))
			if err != nil || n != o.blob {
				blobDone <- -1
				return
			}
			blobDone <- time.Since(t0)
		}()
	}

	call, err := llm.Call(ctx, c, msgs, abp.WithPriority(0))
	if err != nil {
		return bReply{}, err
	}
	fmt.Print(o.paint(colB, "B ▸ ") + o.paint(colMeta, fmt.Sprintf("(over ABP, stream %d) ", call.StreamID())))

	var (
		text      strings.Builder
		chunks    int
		first     time.Duration
		last      = t0
		maxGap    time.Duration
		cancelled bool
	)
	for {
		u, err := call.Recv()
		if err != nil {
			var se *abp.StreamError
			if cancelled && errors.As(err, &se) {
				fmt.Println()
				fmt.Println(o.paint(colMeta, fmt.Sprintf("    ↳ agent B answered the CANCEL with %s after %d chunks: its model stopped generating",
					se.Code, chunks)))
				return bReply{text: strings.TrimSpace(text.String()), stream: call.StreamID(), chunks: chunks,
					first: first, total: time.Since(t0), cancelled: true}, nil
			}
			fmt.Println()
			return bReply{chunks: chunks}, fmt.Errorf("chat with agent B: %w", err)
		}
		if cancelled {
			continue // already in flight when the CANCEL left
		}
		now := time.Now()
		if len(u.Data) > 0 {
			chunks++
			if chunks == 1 {
				first = now.Sub(t0)
			} else if g := now.Sub(last); g > maxGap {
				maxGap = g
			}
			last = now
			text.Write(u.Data)
			fmt.Print(string(u.Data))
		}
		if u.Final {
			break
		}
		if cut > 0 && chunks >= cut {
			cancelled = true
			fmt.Print(o.paint(colCut, " ✂ [A interrupts: CANCEL]"))
			call.Cancel("agent A interrupts")
		}
	}
	fmt.Println()
	fmt.Println(o.paint(colMeta, fmt.Sprintf("    ↳ %d TASK_UPDATE frames · first token after %v · %v in total · longest gap between tokens %v",
		chunks, first.Round(time.Millisecond), time.Since(t0).Round(time.Millisecond), maxGap.Round(time.Millisecond))))
	if blob {
		select {
		case d := <-blobDone:
			if d < 0 {
				fmt.Println(o.paint(colMeta, "    ↳ the background blob failed"))
			} else {
				fmt.Println(o.paint(colMeta, fmt.Sprintf("    ↳ meanwhile a %d-byte blob (priority 7) arrived on the same connection after %v; the chat (priority 0) kept streaming",
					o.blob, d.Round(time.Millisecond))))
			}
		case <-time.After(30 * time.Second):
			fmt.Println(o.paint(colMeta, "    ↳ the background blob is still running"))
		}
	}
	return bReply{text: strings.TrimSpace(text.String()), stream: call.StreamID(), chunks: chunks,
		first: first, total: time.Since(t0)}, nil
}

// flip turns agent A's view of the conversation into agent B's: A's turns
// become "user", B's "assistant".
func flip(msgs []llm.Message) []llm.Message {
	out := make([]llm.Message, len(msgs))
	for i, m := range msgs {
		role := "user"
		if m.Role == "user" {
			role = "assistant"
		}
		out[i] = llm.Message{Role: role, Content: m.Content}
	}
	return out
}

// peerModel returns agent B's model as its chat skill describes it, e.g.
// "qwen2.5:1.5b".
func peerModel(ctx context.Context, c *abp.Conn) string {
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

func hasSkill(c *abp.Conn, ctx context.Context, name string) bool {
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
