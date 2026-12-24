package chatdemo

import (
	"fmt"
	"strings"

	"github.com/evolutionnn/abp-agent-protocol/agents/agentb"
)

// Agent A's decisions are made by its own model, as a short answer that
// Ollama constrains to a JSON schema. Small models (1-2B parameters) cannot
// use native tool calling reliably: they print the tool's schema, invent
// arguments or never call it. Asked one narrow question at a time, with only
// the actions that make sense at that point to choose from, they decide
// well enough for the demo. The rules around them (ask for the file at most
// once, read it before ending, the safety limit) are the code's.

// decideFile asks agent A's model whether to ask agent B for the log now.
func (s *session) decideFile(round int) bool {
	options := []string{"talk", "request_file"}
	describe := map[string]string{
		"talk":         "talk: say something to agent B (ask, react, or discuss)",
		"request_file": "request_file: ask agent B to send " + agentb.LogFileName + ", the network log of your app's connection",
	}
	var lines []string
	for _, o := range options {
		lines = append(lines, "- "+describe[o])
	}
	prompt := fmt.Sprintf("You are Agent A, a mobile app developer, in a conversation with Agent B, a network engineer.\n"+
		"Your task: %s\n\nConversation so far:\n%s\n\nWhat do you do next? Options:\n%s\n"+
		"Think about it in one sentence (reason), then pick the action.",
		s.o.Task, s.transcript(), strings.Join(lines, "\n"))
	schema := map[string]any{
		"type": "object",
		"properties": map[string]any{
			"reason": map[string]any{"type": "string"},
			"action": map[string]any{"type": "string", "enum": options},
		},
		"required": []string{"reason", "action"},
	}
	var d struct {
		Reason string `json:"reason"`
		Action string `json:"action"`
	}
	if err := s.a.JSON(s.ctx, prompt, schema, &d, 160); err != nil {
		d.Action, d.Reason = "talk", "no decision ("+err.Error()+"); talking on"
	}
	s.send(Event{Kind: KindDecision, Agent: "A", Turn: round, Text: d.Action, Info: map[string]any{
		"question": "Ask agent B for " + agentb.LogFileName + " now?",
		"options":  options,
		"reason":   strings.TrimSpace(d.Reason),
	}})
	return d.Action == "request_file"
}

// judgeDone asks agent A's model whether agent B's reply gives a concrete
// fix, which completes agent A's task.
func (s *session) judgeDone(round int, reply string) bool {
	prompt := "Read this message from a network engineer:\n\n\"" + reply + "\"\n\n" +
		"Does the message tell the developer a concrete change to make (for example: use X, move Y, set Z, enable W)? " +
		"General explanations or questions do not count."
	schema := map[string]any{
		"type":       "object",
		"properties": map[string]any{"proposes_fix": map[string]any{"type": "boolean"}},
		"required":   []string{"proposes_fix"},
	}
	var d struct {
		ProposesFix bool `json:"proposes_fix"`
	}
	action, reason := "continue", "no concrete fix yet"
	if err := s.a.JSON(s.ctx, prompt, schema, &d, 30); err != nil {
		reason = "no decision (" + err.Error() + "); going on"
	} else if d.ProposesFix {
		action, reason = "end", "agent B proposed a concrete fix"
	}
	s.send(Event{Kind: KindDecision, Agent: "A", Turn: round, Text: action, Info: map[string]any{
		"question": "Does agent B's last answer give a concrete fix?",
		"options":  []string{"continue", "end"},
		"reason":   reason,
	}})
	return action == "end"
}
