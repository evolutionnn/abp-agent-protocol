// Package abpskills connects the protocol-agnostic skills to ABP: it serves
// a skills.Registry on an abp.Server and calls skills over an abp.Conn.
// The HTTP baseline does the same with JSON-RPC (baseline/), so both stacks
// run identical skill code.
package abpskills

import (
	"context"
	"errors"
	"io"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Register serves every skill in reg on srv.
func Register(srv *abp.Server, reg skills.Registry) {
	for _, info := range reg.Describe() {
		s := reg[info.Name]
		srv.HandleSkill(info.Name, info.Desc, func(ctx context.Context, req *abp.Request, w *abp.UpdateWriter) error {
			err := s.Run(ctx, FromFrame(req.Params, req.Body), func(u skills.Update) error {
				return w.Update(ctx, abp.Update{
					Seq: u.Seq, Progress: u.Progress, Data: u.Data,
					Binary: u.Kind == skills.Binary, Final: u.Final,
				})
			})
			if errors.Is(err, skills.ErrInvalidParams) {
				// ABP has no INVALID_PARAMS code; the message says what was wrong.
				return &abp.HandlerError{Code: frame.ErrInternal, Msg: err.Error()}
			}
			return err
		})
	}
}

// ToFrame converts skills.Params to a TASK_REQUEST's params. Data up to
// frame.InlineMax goes inline; larger data is returned as the request body.
func ToFrame(p skills.Params) (frame.Params, []byte) {
	fp := frame.Params{
		Size: uint32(max(p.Size, 0)), Kind: string(p.Kind),
		Tokens: uint32(max(p.Tokens, 0)), TokenDelayMS: uint32(max(p.TokenDelayMS, 0)),
		Steps: uint32(max(p.Steps, 0)), StepDelayMS: uint32(max(p.StepDelayMS, 0)),
	}
	switch {
	case len(p.Data) > frame.InlineMax:
		return fp, p.Data
	case p.DataKind == skills.Binary:
		fp.Bin = p.Data
	default:
		fp.Text = string(p.Data)
	}
	return fp, nil
}

// FromFrame converts a TASK_REQUEST's params and body to skills.Params. A
// body is treated as binary data.
func FromFrame(fp frame.Params, body []byte) skills.Params {
	p := skills.Params{
		Size: int(fp.Size), Kind: skills.Kind(fp.Kind),
		Tokens: int(fp.Tokens), TokenDelayMS: int(fp.TokenDelayMS),
		Steps: int(fp.Steps), StepDelayMS: int(fp.StepDelayMS),
	}
	switch {
	case body != nil:
		p.Data, p.DataKind = body, skills.Binary
	case len(fp.Bin) > 0:
		p.Data, p.DataKind = fp.Bin, skills.Binary
	default:
		p.Data, p.DataKind = []byte(fp.Text), skills.Text
	}
	return p
}

// Stream calls a skill over c and passes each update to fn, in order. It
// returns nil after the final update.
func Stream(ctx context.Context, c *abp.Conn, skill string, p skills.Params, fn func(skills.Update) error, opts ...abp.CallOption) error {
	fp, body := ToFrame(p)
	call, err := c.Call(ctx, skill, fp, body, opts...)
	if err != nil {
		return err
	}
	for {
		u, err := call.Recv()
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF // stream ended without a final update
		}
		if err != nil {
			return err
		}
		kind := skills.Text
		if u.Binary {
			kind = skills.Binary
		}
		if err := fn(skills.Update{Seq: u.Seq, Progress: u.Progress, Data: u.Data, Kind: kind, Final: u.Final}); err != nil {
			call.Reset()
			return err
		}
		if u.Final {
			return nil
		}
	}
}
