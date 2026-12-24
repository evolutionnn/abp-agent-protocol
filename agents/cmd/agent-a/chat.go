package main

import (
	"context"
	"fmt"
	"sync"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/chatdemo"
)

// chatOpts configures the language-model demo (agent-a -llm).
type chatOpts struct {
	model, ollama, task, lang string
	maxRounds, interrupt      int
	file, maxTokens           int
	color                     bool
	logDir                    string
}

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
	colAct  = "1;35" // bold magenta: agent A's decisions
)

// chatDemo runs the agent (package chatdemo) and prints what happens.
func chatDemo(ctx context.Context, c *abp.Conn, o chatOpts) error {
	fmt.Println()
	fmt.Println("== 2. Agent A works on a task with agent B over ABP")
	var (
		mu        sync.Mutex
		streaming bool     // a turn is being printed word by word
		held      []string // lines that wait for it to end
	)
	line := func(l string) {
		if streaming {
			held = append(held, l)
			return
		}
		fmt.Println(l)
	}
	err := chatdemo.Run(ctx, c, chatdemo.Options{
		ModelA: o.model, Ollama: o.ollama, Task: o.task, Lang: o.lang,
		MaxRounds: o.maxRounds, Interrupt: o.interrupt, File: o.file, MaxTokensA: o.maxTokens, LogDir: o.logDir,
	}, func(e chatdemo.Event) {
		mu.Lock()
		defer mu.Unlock()
		switch e.Kind {
		case chatdemo.KindStart:
			say("task of agent A: %s", e.Topic)
			say("agent A: %s, runs here; agent B: %s, reached only over ABP; safety limit: %v rounds", e.Model, e.Text, e.Info["max_rounds"])
		case chatdemo.KindDecision:
			fmt.Println()
			fmt.Println(o.paint(colAct, "◆ A decides: ") + fmt.Sprintf("%v → %s", e.Info["question"], o.paint(colAct, e.Text)) +
				o.paint(colMeta, fmt.Sprintf("  (%v)", e.Info["reason"])))
		case chatdemo.KindAttach:
			lines, _ := e.Info["lines"].([]string)
			fmt.Println()
			fmt.Println(o.paint(colAct, "◆ ") + fmt.Sprintf("%s arrived (%v bytes); agent A reads its last %d lines", e.Text, e.Info["bytes"], len(lines)))
			for _, l := range lines {
				fmt.Println(o.paint(colMeta, "    | "+l))
			}
		case chatdemo.KindFile:
			if e.Done {
				if e.Text != "" {
					line(o.paint(colMeta, "    ↳ the file transfer failed: "+e.Text))
				} else {
					line(o.paint(colMeta, fmt.Sprintf("    ↳ file transfer done: %d bytes on stream %d (priority 7), beside the chat (priority 0)", e.Bytes, e.Stream)))
				}
			}
		case chatdemo.KindTurnStart:
			fmt.Println()
			streaming = true
			switch {
			case e.Agent == "B":
				fmt.Print(o.paint(colB, "B ▸ ") + o.paint(colMeta, fmt.Sprintf("(over ABP, stream %d) ", e.Stream)))
			case e.Info["final"] == true:
				fmt.Print(o.paint(colA, "A ▸ ") + o.paint(colMeta, "(closing note, not sent) "))
			default:
				fmt.Print(o.paint(colA, "A ▸ ") + o.paint(colMeta, fmt.Sprintf("(%s, local) ", e.Model)))
			}
		case chatdemo.KindToken:
			fmt.Print(e.Text)
		case chatdemo.KindCancel:
			fmt.Print(o.paint(colCut, " ✂ [A interrupts: CANCEL]"))
		case chatdemo.KindTurnEnd:
			streaming = false
			fmt.Println()
			defer func() {
				for _, l := range held {
					fmt.Println(l)
				}
				held = nil
			}()
			if e.Agent == "A" {
				return
			}
			st := e.Stats
			if st.Cancelled {
				fmt.Println(o.paint(colMeta, fmt.Sprintf("    ↳ agent B answered the CANCEL with CANCELLED after %d chunks (%.1f ms later): its model stopped generating",
					st.Chunks, st.CancelRTTMS)))
			} else {
				fmt.Println(o.paint(colMeta, fmt.Sprintf("    ↳ %d TASK_UPDATE frames · first token after %.0f ms · %.0f ms in total · longest gap between tokens %.0f ms",
					st.Chunks, st.FirstMS, st.TotalMS, st.MaxGapMS)))
			}
		case chatdemo.KindLimit:
			fmt.Println()
			fmt.Println(o.paint(colCut, "■ safety limit reached: ") + e.Text)
		case chatdemo.KindDone:
			fmt.Println()
			by := "agent A"
			if e.Info["ended_by"] == "limit" {
				by = "the safety limit"
			}
			say("ended by %s (%v): %d chat tasks, %d TASK_UPDATE frames from agent B, all on one TCP connection", by, e.Info["reason"], e.Stats.Tasks, e.Stats.Chunks)
			if e.Text != "" {
				fmt.Printf("\nConversation logged to %s\n", e.Text)
			}
		}
	})
	if err != nil {
		fmt.Println()
	}
	return err
}
