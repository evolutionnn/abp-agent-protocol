// Package jsonrpc defines the JSON-RPC 2.0 messages the HTTP baseline sends,
// shared by the server and the client.
//
// The format mirrors what JSON-based agent protocols (A2A, MCP) actually do
// (IMPLEMENTATION_PLAN.md §2.4, §4.5):
//
//	POST /rpc  {"jsonrpc":"2.0","id":1,"method":"tasks/echo","params":{...}}
//
// A unary call gets one JSON response. A streaming call (Accept:
// text/event-stream) gets one SSE event per update, each holding a full
// JSON-RPC response. Text payloads travel as JSON strings ("text"), binary
// payloads as base64 ("bin").
package jsonrpc

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
)

// Version is the JSON-RPC version string.
const Version = "2.0"

// MethodPrefix is prepended to a skill name to form the method name.
const MethodPrefix = "tasks/"

// EventMethod is the method of the notifications sent on GET /events.
const EventMethod = "events/push"

// Method returns the method name for a skill.
func Method(skill string) string { return MethodPrefix + skill }

// SkillName extracts the skill name from a method name.
func SkillName(method string) (string, bool) {
	s, ok := strings.CutPrefix(method, MethodPrefix)
	return s, ok && s != ""
}

// Request is a JSON-RPC request.
type Request struct {
	JSONRPC string `json:"jsonrpc"`
	ID      *int64 `json:"id"`
	Method  string `json:"method"`
	Params  Params `json:"params"`
}

// Params is the wire form of skills.Params.
type Params struct {
	Size         int    `json:"size,omitempty"`
	Kind         string `json:"kind,omitempty"`
	Text         string `json:"text,omitempty"`
	Bin          []byte `json:"bin,omitempty"`
	Tokens       int    `json:"tokens,omitempty"`
	TokenDelayMS int    `json:"token_delay_ms,omitempty"`
	Steps        int    `json:"steps,omitempty"`
	StepDelayMS  int    `json:"step_delay_ms,omitempty"`
}

// FromSkillParams converts skills.Params to the wire form.
func FromSkillParams(p skills.Params) Params {
	w := Params{
		Size:         p.Size,
		Kind:         string(p.Kind),
		Tokens:       p.Tokens,
		TokenDelayMS: p.TokenDelayMS,
		Steps:        p.Steps,
		StepDelayMS:  p.StepDelayMS,
	}
	if p.DataKind == skills.Binary {
		w.Bin = p.Data
	} else {
		w.Text = string(p.Data)
	}
	return w
}

// SkillParams converts the wire form to skills.Params.
func (w Params) SkillParams() (skills.Params, error) {
	p := skills.Params{
		Size:         w.Size,
		Kind:         skills.Kind(w.Kind),
		Tokens:       w.Tokens,
		TokenDelayMS: w.TokenDelayMS,
		Steps:        w.Steps,
		StepDelayMS:  w.StepDelayMS,
	}
	switch {
	case w.Text != "" && len(w.Bin) > 0:
		return p, errors.New("params has both text and bin")
	case len(w.Bin) > 0:
		p.Data, p.DataKind = w.Bin, skills.Binary
	default:
		p.Data, p.DataKind = []byte(w.Text), skills.Text
	}
	return p, nil
}

// Update is the wire form of skills.Update.
type Update struct {
	Seq      uint32 `json:"seq"`
	Progress uint8  `json:"progress"`
	Text     string `json:"text,omitempty"`
	Bin      []byte `json:"bin,omitempty"`
	Final    bool   `json:"final,omitempty"`
}

// FromSkillUpdate converts skills.Update to the wire form.
func FromSkillUpdate(u skills.Update) Update {
	w := Update{Seq: u.Seq, Progress: u.Progress, Final: u.Final}
	if u.Kind == skills.Binary {
		w.Bin = u.Data
	} else {
		w.Text = string(u.Data)
	}
	return w
}

// SkillUpdate converts the wire form to skills.Update.
func (w Update) SkillUpdate() skills.Update {
	u := skills.Update{Seq: w.Seq, Progress: w.Progress, Final: w.Final}
	if len(w.Bin) > 0 {
		u.Data, u.Kind = w.Bin, skills.Binary
	} else {
		u.Data, u.Kind = []byte(w.Text), skills.Text
	}
	return u
}

// Response is a JSON-RPC response: exactly one of Result and Error is set.
// ID is null when the request could not be parsed.
type Response struct {
	JSONRPC string  `json:"jsonrpc"`
	ID      *int64  `json:"id"`
	Result  *Update `json:"result,omitempty"`
	Error   *Error  `json:"error,omitempty"`
}

// Error is a JSON-RPC error object.
type Error struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return fmt.Sprintf("jsonrpc error %d: %s", e.Code, e.Message) }

// Standard JSON-RPC error codes, plus the LSP code for a cancelled request.
const (
	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeInternal       = -32603
	CodeCancelled      = -32800
)

// Event is the params of an EventMethod notification: the HTTP counterpart
// of an ABP push stream (§3.6). RelatedTask optionally names the request ID
// of the task the event is about.
type Event struct {
	Update
	RelatedTask int64 `json:"related_task,omitempty"`
}

// Notification is a JSON-RPC notification carrying an Event.
type Notification struct {
	JSONRPC string `json:"jsonrpc"`
	Method  string `json:"method"`
	Params  Event  `json:"params"`
}

// AppendSSE appends v as one Server-Sent Event ("data: <json>\n\n").
// encoding/json never emits a raw newline, so one data line is enough.
func AppendSSE(b []byte, v any) ([]byte, error) {
	j, err := json.Marshal(v)
	if err != nil {
		return b, err
	}
	b = append(b, "data: "...)
	b = append(b, j...)
	return append(b, '\n', '\n'), nil
}

// SSEReader reads the data of Server-Sent Events from a stream. It supports
// the subset the baseline uses: "data:" lines, comment lines (":") and blank
// lines between events. Other fields are ignored.
type SSEReader struct {
	r    *bufio.Reader
	data []byte
}

// NewSSEReader returns a reader over r.
func NewSSEReader(r io.Reader) *SSEReader {
	return &SSEReader{r: bufio.NewReaderSize(r, 32<<10)}
}

// Next returns the data of the next event. The slice is valid until the
// next call. It returns io.EOF at the end of the stream.
func (s *SSEReader) Next() ([]byte, error) {
	s.data = s.data[:0]
	have := false
	for {
		line, err := s.readLine()
		if err != nil {
			if have && len(line) == 0 {
				return s.data, nil
			}
			return nil, err
		}
		line = bytes.TrimSuffix(line, []byte{'\r'})
		switch {
		case len(line) == 0:
			if have {
				return s.data, nil
			}
		case line[0] == ':':
			// comment, used as a keep-alive
		default:
			field, value, _ := bytes.Cut(line, []byte{':'})
			if string(field) != "data" {
				continue
			}
			value = bytes.TrimPrefix(value, []byte{' '})
			if have {
				s.data = append(s.data, '\n')
			}
			s.data = append(s.data, value...)
			have = true
		}
	}
}

// readLine returns one line without its '\n'. Lines longer than the
// underlying buffer (large base64 payloads) are joined.
func (s *SSEReader) readLine() ([]byte, error) {
	var long []byte
	for {
		chunk, err := s.r.ReadSlice('\n')
		if err == nil {
			chunk = chunk[:len(chunk)-1]
			if long != nil {
				return append(long, chunk...), nil
			}
			return chunk, nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			long = append(long, chunk...)
			continue
		}
		return append(long, chunk...), err
	}
}
