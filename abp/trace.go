package abp

import (
	"fmt"
	"strings"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/codec"
	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// TraceEvent describes one frame a connection sent or received. Config.Trace
// receives one per frame; the demo agents write them to a log so the
// protocol's work can be shown frame by frame.
type TraceEvent struct {
	Time   time.Time
	Sent   bool // false: received
	Header frame.Header
	// Detail is a short, human-readable summary of the payload, e.g.
	// `skill="chat" priority=0 body_len=812` for a TASK_REQUEST.
	Detail string
}

// String formats the event as one log line, without the time.
func (e TraceEvent) String() string {
	dir := "<-"
	if e.Sent {
		dir = "->"
	}
	flags := ""
	if e.Header.Flags != 0 {
		flags = " [" + e.Header.Flags.String() + "]"
	}
	return fmt.Sprintf("%s %-13s stream=%-3d len=%-5d%s %s",
		dir, e.Header.Type, e.Header.StreamID, e.Header.Length, flags, e.Detail)
}

// trace reports a frame to Config.Trace. cd decodes codec payloads; nil
// means none is known yet (before the peer's HELLO).
func (c *Conn) trace(sent bool, h frame.Header, p []byte, cd codec.Codec) {
	c.cfg.Trace(TraceEvent{Time: time.Now(), Sent: sent, Header: h, Detail: describe(h.Type, p, cd)})
}

// describe summarises a frame payload. It never fails: a payload it cannot
// decode is described as such.
func describe(t frame.Type, p []byte, cd codec.Codec) string {
	bad := func(err error) string { return "(undecodable: " + err.Error() + ")" }
	switch t {
	case frame.TypeHello:
		h, err := frame.ParseHello(p)
		if err != nil {
			return bad(err)
		}
		return fmt.Sprintf("agent=%q codec=%s max_frame=%d stream_window=%d conn_window=%d max_streams=%d",
			h.AgentID, h.Codec, h.MaxFrameSize, h.StreamWindow, h.ConnWindow, h.MaxStreams)
	case frame.TypeCapabilities:
		var caps frame.Capabilities
		if cd == nil {
			return ""
		}
		if err := codec.Unmarshal(cd, p, &caps); err != nil {
			return bad(err)
		}
		names := make([]string, len(caps.Skills))
		for i, s := range caps.Skills {
			names[i] = s.Name
		}
		return "skills=" + strings.Join(names, ",")
	case frame.TypeTaskRequest:
		var r frame.TaskRequest
		if cd == nil {
			return ""
		}
		if err := codec.Unmarshal(cd, p, &r); err != nil {
			return bad(err)
		}
		return fmt.Sprintf("skill=%q priority=%d body_len=%d", r.Skill, r.Priority, r.BodyLen)
	case frame.TypeTaskUpdate:
		var u frame.TaskUpdate
		if cd == nil {
			return ""
		}
		if err := codec.Unmarshal(cd, p, &u); err != nil {
			return bad(err)
		}
		s := fmt.Sprintf("seq=%d progress=%d", u.Seq, u.Progress)
		if u.Text != "" {
			s += " text=" + clip(u.Text)
		}
		if len(u.Bin) > 0 {
			s += fmt.Sprintf(" bin=%dB", len(u.Bin))
		}
		if u.BodyLen > 0 {
			s += fmt.Sprintf(" body_len=%d", u.BodyLen)
		}
		if u.RelatedStream != 0 {
			s += fmt.Sprintf(" related_stream=%d", u.RelatedStream)
		}
		return s
	case frame.TypeData:
		return fmt.Sprintf("%d body bytes", len(p))
	case frame.TypeCancel:
		reason, err := frame.ParseCancel(p)
		if err != nil {
			return bad(err)
		}
		return fmt.Sprintf("reason=%q", reason)
	case frame.TypeRstStream:
		code, err := frame.ParseRstStream(p)
		if err != nil {
			return bad(err)
		}
		return "code=" + code.String()
	case frame.TypePing:
		return ""
	case frame.TypeWindowUpdate:
		inc, err := frame.ParseWindowUpdate(p)
		if err != nil {
			return bad(err)
		}
		return fmt.Sprintf("increment=%d", inc)
	case frame.TypeError:
		code, msg, err := frame.ParseError(p)
		if err != nil {
			return bad(err)
		}
		return fmt.Sprintf("code=%s msg=%q", code, msg)
	case frame.TypeGoAway:
		last, code, err := frame.ParseGoAway(p)
		if err != nil {
			return bad(err)
		}
		return fmt.Sprintf("last_stream=%d code=%s", last, code)
	}
	return ""
}

// clip quotes s, shortened to 60 runes.
func clip(s string) string {
	r := []rune(s)
	if len(r) > 60 {
		return fmt.Sprintf("%q…", string(r[:60]))
	}
	return fmt.Sprintf("%q", s)
}
