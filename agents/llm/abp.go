package llm

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Skill is the name the chat skill is served under.
const Skill = "chat"

// Serve registers the chat skill on srv: replies come from c, steered by the
// system prompt. logf, if not nil, gets one line per task.
func Serve(srv *abp.Server, c *Client, system string, logf func(format string, args ...any)) {
	if logf == nil {
		logf = func(string, ...any) {}
	}
	desc := fmt.Sprintf("talks with a real language model (%s via Ollama)", c.Model)
	srv.HandleSkill(Skill, desc, func(ctx context.Context, req *abp.Request, w *abp.UpdateWriter) error {
		var r Request
		if err := json.Unmarshal(req.Body, &r); err != nil || len(r.Messages) == 0 {
			return &abp.HandlerError{Code: frame.ErrInternal, Msg: "chat: the body must be a JSON llm.Request with at least one message"}
		}
		msgs := append([]Message{{Role: "system", Content: system}}, r.Messages...)
		start := time.Now()
		var seq uint32
		_, err := c.Chat(ctx, msgs, func(s string) error {
			seq++
			return w.Update(ctx, abp.Update{Seq: seq, Data: []byte(s)})
		})
		if err != nil {
			if ctx.Err() != nil {
				logf("chat task %d: model stopped after %d chunks (%v): %v", req.StreamID, seq, time.Since(start).Round(time.Millisecond), context.Cause(ctx))
				return ctx.Err()
			}
			logf("chat task %d: %v", req.StreamID, err)
			return &abp.HandlerError{Code: frame.ErrInternal, Msg: err.Error()}
		}
		logf("chat task %d: %d chunks in %v", req.StreamID, seq, time.Since(start).Round(time.Millisecond))
		return w.Update(ctx, abp.Update{Seq: seq + 1, Progress: 100, Final: true})
	})
}

// Call sends a conversation to the peer's chat skill over c and returns the
// call; read the reply with Call.Recv until an update with Final set.
func Call(ctx context.Context, c *abp.Conn, msgs []Message, opts ...abp.CallOption) (*abp.Call, error) {
	body, err := json.Marshal(Request{Messages: msgs})
	if err != nil {
		return nil, err
	}
	return c.Call(ctx, Skill, frame.Params{Kind: "json"}, body, opts...)
}
