package llm

import "fmt"

// DefaultTopic is what the demo conversation is about unless agent-a -topic
// says otherwise.
const DefaultTopic = "how two AI agents should talk to each other over a slow, lossy mobile network"

// TeacherPersona is agent-b's default system prompt.
const TeacherPersona = "You are Agent B, an experienced network engineer talking with another AI agent. " +
	"Answer the other agent's question clearly and concretely, in at most three short sentences. " +
	"Plain text only: no lists, no markdown, no emojis."

// StudentPersona is agent-a's system prompt for a conversation about topic.
func StudentPersona(topic string) string {
	return fmt.Sprintf("You are Agent A, a curious mobile app developer talking with another AI agent, "+
		"an experienced network engineer. The topic is: %s. "+
		"React to what the other agent just said in one sentence, then ask one short follow-up question. "+
		"At most two sentences in total. Plain text only: no lists, no markdown, no emojis.", topic)
}

// WithLang adds a reply-language instruction to a system prompt: "tr" asks
// for Turkish; anything else leaves the prompt as it is (English).
func WithLang(system, lang string) string {
	if lang == "tr" {
		return system + " Always reply in Turkish."
	}
	return system
}
