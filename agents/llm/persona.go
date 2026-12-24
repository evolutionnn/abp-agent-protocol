package llm

import "fmt"

// DefaultTask is what agent A sets out to do unless it is told otherwise.
const DefaultTask = "Your app feels slow on mobile data. Find out why and how to fix it."

// Tasks are ready-made tasks for agent A; each fits the connection log agent
// B can send.
var Tasks = []string{
	DefaultTask,
	"Chat messages in your app arrive seconds late while photos upload. Find the cause and a fix.",
	"Your app's requests time out on a weak cell signal. Find out why and what to change.",
}

// TeacherPersona is agent B's default system prompt.
const TeacherPersona = "You are Agent B, an experienced network engineer talking with another AI agent. " +
	"Answer the other agent clearly and concretely, in at most three short sentences. " +
	"When you know the cause of a problem, name a concrete fix. " +
	"Plain text only: no lists, no markdown, no emojis."

// AgentAPersona is agent A's system prompt for task.
func AgentAPersona(task string) string {
	return fmt.Sprintf("You are Agent A, a mobile app developer, talking with Agent B, an experienced network engineer, "+
		"through an agent protocol. Your task: %s "+
		"Each turn: at most two short sentences to agent B. React to what it said and move your task forward. "+
		"Plain text only: no lists, no markdown, no emojis.", task)
}

// WithLang adds a reply-language instruction to a system prompt: "tr" asks
// for Turkish; anything else leaves the prompt as it is (English).
func WithLang(system, lang string) string {
	if lang == "tr" {
		return system + " Always reply in Turkish."
	}
	return system
}
