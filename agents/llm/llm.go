// Package llm lets the demo agents talk through a real language model served
// by Ollama (https://ollama.com), instead of the deterministic mock behind
// the generate skill.
//
// It is for the live demo only. Model output differs from run to run, so the
// chat skill is never part of skills.Default() and never benchmarked: the
// benchmarks keep using the deterministic skills (IMPLEMENTATION_PLAN.md
// §4.1).
//
// Over ABP the chat skill takes the conversation so far as a JSON body
// (Request) and streams the reply back one TASK_UPDATE per model chunk,
// ending with an empty final update. CANCEL stops the model: the handler's
// context is cancelled, which aborts the request to Ollama.
package llm

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
)

// DefaultURL is where Ollama listens unless OLLAMA_HOST says otherwise.
const DefaultURL = "http://127.0.0.1:11434"

// URLFromEnv returns OLLAMA_HOST as a URL, or DefaultURL.
func URLFromEnv() string {
	h := os.Getenv("OLLAMA_HOST")
	if h == "" {
		return DefaultURL
	}
	if !strings.Contains(h, "://") {
		h = "http://" + h
	}
	return h
}

// Message is one turn of a conversation. Role is "system", "user" or
// "assistant", from the point of view of the model that reads it.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// Request is the body of a chat task: the conversation so far, seen from the
// serving agent's side (the caller's turns are "user", the server's own
// earlier replies "assistant"). The server adds its own system prompt.
type Request struct {
	Messages []Message `json:"messages"`
}

// Client talks to one model on an Ollama server.
type Client struct {
	URL   string // Ollama base URL, e.g. DefaultURL
	Model string // e.g. "qwen2.5:1.5b"
	// MaxTokens caps the reply length (Ollama's num_predict). 0: no cap.
	MaxTokens int
	HTTP      *http.Client
}

// Chat sends msgs to the model and calls onChunk with each piece of the reply
// as it is generated. It returns the whole reply. Cancelling ctx stops the
// model.
func (c *Client) Chat(ctx context.Context, msgs []Message, onChunk func(string) error) (string, error) {
	opts := map[string]any{}
	if c.MaxTokens > 0 {
		opts["num_predict"] = c.MaxTokens
	}
	req, err := json.Marshal(map[string]any{
		"model": c.Model, "messages": msgs, "stream": true, "options": opts,
	})
	if err != nil {
		return "", err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.URL, "/")+"/api/chat", bytes.NewReader(req))
	if err != nil {
		return "", err
	}
	hreq.Header.Set("Content-Type", "application/json")
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(hreq)
	if err != nil {
		return "", fmt.Errorf("ollama at %s: %w (is `ollama serve` running?)", c.URL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e struct{ Error string }
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return "", fmt.Errorf("ollama %s: %s %s", c.Model, resp.Status, e.Error)
	}

	var all strings.Builder
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		var chunk struct {
			Message Message `json:"message"`
			Done    bool    `json:"done"`
			Error   string  `json:"error"`
		}
		if err := json.Unmarshal(sc.Bytes(), &chunk); err != nil {
			return all.String(), fmt.Errorf("ollama: bad chunk: %w", err)
		}
		if chunk.Error != "" {
			return all.String(), errors.New("ollama: " + chunk.Error)
		}
		if s := chunk.Message.Content; s != "" {
			all.WriteString(s)
			if err := onChunk(s); err != nil {
				return all.String(), err
			}
		}
		if chunk.Done {
			return all.String(), nil
		}
	}
	if err := ctx.Err(); err != nil {
		return all.String(), err
	}
	if err := sc.Err(); err != nil {
		return all.String(), err
	}
	return all.String(), errors.New("ollama: reply ended early")
}

// Warm loads the model into memory, so the first reply of a live demo does
// not wait for it (several seconds on a cold start).
func (c *Client) Warm(ctx context.Context) error {
	body, _ := json.Marshal(map[string]any{"model": c.Model, "keep_alive": "30m"})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.URL, "/")+"/api/generate", bytes.NewReader(body))
	if err != nil {
		return err
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("ollama at %s: %w (is `ollama serve` running?)", c.URL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var e struct{ Error string }
		_ = json.NewDecoder(resp.Body).Decode(&e)
		return fmt.Errorf("ollama %s: %s %s", c.Model, resp.Status, e.Error)
	}
	return nil
}

// JSON asks the model for an answer that matches schema (Ollama's
// structured outputs: the reply is constrained to the schema) and decodes it
// into out. It runs at temperature 0, so the same prompt gives the same
// answer, and is meant for short decisions, not conversation.
func (c *Client) JSON(ctx context.Context, prompt string, schema, out any, maxTokens int) error {
	req, err := json.Marshal(map[string]any{
		"model": c.Model, "stream": false, "format": schema,
		"messages": []Message{{Role: "user", Content: prompt}},
		"options":  map[string]any{"temperature": 0, "num_predict": maxTokens},
	})
	if err != nil {
		return err
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.URL, "/")+"/api/chat", bytes.NewReader(req))
	if err != nil {
		return err
	}
	hreq.Header.Set("Content-Type", "application/json")
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(hreq)
	if err != nil {
		return fmt.Errorf("ollama at %s: %w", c.URL, err)
	}
	defer resp.Body.Close()
	var r struct {
		Message Message `json:"message"`
		Error   string  `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return err
	}
	if r.Error != "" {
		return errors.New("ollama: " + r.Error)
	}
	if err := json.Unmarshal([]byte(r.Message.Content), out); err != nil {
		return fmt.Errorf("ollama %s: answer does not match the schema (%w): %q", c.Model, err, r.Message.Content)
	}
	return nil
}
