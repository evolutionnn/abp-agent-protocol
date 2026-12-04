package frame

import (
	"encoding/binary"
	"unicode/utf8"
)

// Defaults that apply until the peer's HELLO arrives (§3.3). A HELLO can
// raise them but never lower them.
const (
	DefaultStreamWindow uint32 = 65536
	DefaultConnWindow   uint32 = 65536
	DefaultMaxStreams   uint32 = 100

	// MaxWindow is the largest window a HELLO may declare, as in HTTP/2.
	MaxWindow uint32 = 1<<31 - 1
	// MaxAgentIDLen bounds agent_id so a HELLO always fits in a default
	// frame.
	MaxAgentIDLen = 1024

	helloFixedLen = 20
)

// Hello is the HELLO payload: a fixed binary layout, big-endian, never
// codec-encoded (§3.3).
//
//	offset size field
//	0      1    codec           encoding of every codec payload this side sends
//	1      1    reserved        must be 0
//	2      4    max_frame_size  largest frame this side accepts
//	6      4    stream_window   initial receive window per stream
//	10     4    conn_window     initial receive window for the connection
//	14     4    max_streams     concurrent streams this side accepts
//	18     2    agent_id_len
//	20     n    agent_id        UTF-8
type Hello struct {
	Codec        Codec
	MaxFrameSize uint32
	StreamWindow uint32
	ConnWindow   uint32
	MaxStreams   uint32
	AgentID      string
}

// DefaultHello returns a HELLO that declares the spec defaults.
func DefaultHello(agentID string, codec Codec) Hello {
	return Hello{
		Codec:        codec,
		MaxFrameSize: DefaultMaxFrameSize,
		StreamWindow: DefaultStreamWindow,
		ConnWindow:   DefaultConnWindow,
		MaxStreams:   DefaultMaxStreams,
		AgentID:      agentID,
	}
}

// Validate checks the HELLO rules (§3.3). An unknown codec is
// UNSUPPORTED_CODEC; every other violation is PROTOCOL:
//   - max_frame_size between 16 384 and 2^24 - 1,
//   - each window at least 65 536, at least 2 × max_frame_size (so a
//     full-size head frame always fits eventually), and at most 2^31 - 1,
//   - max_streams at least 100,
//   - agent_id valid UTF-8 and at most MaxAgentIDLen bytes.
func (h Hello) Validate() error {
	if !h.Codec.Known() {
		return errorf(ErrUnsupportedCodec, "codec %d", uint8(h.Codec))
	}
	if h.MaxFrameSize < DefaultMaxFrameSize || h.MaxFrameSize > MaxFrameSizeLimit {
		return errorf(ErrProtocol, "max_frame_size %d outside %d..%d", h.MaxFrameSize, DefaultMaxFrameSize, MaxFrameSizeLimit)
	}
	minWindow := 2 * h.MaxFrameSize
	for _, w := range []struct {
		name string
		v    uint32
		def  uint32
	}{{"stream_window", h.StreamWindow, DefaultStreamWindow}, {"conn_window", h.ConnWindow, DefaultConnWindow}} {
		switch {
		case w.v < w.def:
			return errorf(ErrProtocol, "%s %d is below the default %d", w.name, w.v, w.def)
		case w.v < minWindow:
			return errorf(ErrProtocol, "%s %d is below 2 × max_frame_size (%d)", w.name, w.v, minWindow)
		case w.v > MaxWindow:
			return errorf(ErrProtocol, "%s %d exceeds %d", w.name, w.v, MaxWindow)
		}
	}
	if h.MaxStreams < DefaultMaxStreams {
		return errorf(ErrProtocol, "max_streams %d is below the default %d", h.MaxStreams, DefaultMaxStreams)
	}
	if len(h.AgentID) > MaxAgentIDLen {
		return errorf(ErrProtocol, "agent_id is %d bytes, limit %d", len(h.AgentID), MaxAgentIDLen)
	}
	if !utf8.ValidString(h.AgentID) {
		return errorf(ErrProtocol, "agent_id is not valid UTF-8")
	}
	return nil
}

// AppendTo appends the encoded HELLO payload to b. It does not validate;
// call Validate first.
func (h Hello) AppendTo(b []byte) []byte {
	b = append(b, uint8(h.Codec), 0)
	b = binary.BigEndian.AppendUint32(b, h.MaxFrameSize)
	b = binary.BigEndian.AppendUint32(b, h.StreamWindow)
	b = binary.BigEndian.AppendUint32(b, h.ConnWindow)
	b = binary.BigEndian.AppendUint32(b, h.MaxStreams)
	b = binary.BigEndian.AppendUint16(b, uint16(len(h.AgentID)))
	return append(b, h.AgentID...)
}

// ParseHello decodes and validates a HELLO payload. A payload whose length
// does not match agent_id_len is FRAME_SIZE; a non-zero reserved byte is
// PROTOCOL; the rest is checked by Validate.
func ParseHello(p []byte) (Hello, error) {
	if len(p) < helloFixedLen {
		return Hello{}, errorf(ErrFrameSize, "HELLO payload is %d bytes, at least %d needed", len(p), helloFixedLen)
	}
	n := int(binary.BigEndian.Uint16(p[18:20]))
	if len(p) != helloFixedLen+n {
		return Hello{}, errorf(ErrFrameSize, "HELLO payload is %d bytes, agent_id_len says %d", len(p), helloFixedLen+n)
	}
	h := Hello{
		Codec:        Codec(p[0]),
		MaxFrameSize: binary.BigEndian.Uint32(p[2:6]),
		StreamWindow: binary.BigEndian.Uint32(p[6:10]),
		ConnWindow:   binary.BigEndian.Uint32(p[10:14]),
		MaxStreams:   binary.BigEndian.Uint32(p[14:18]),
		AgentID:      string(p[20:]),
	}
	if p[1] != 0 {
		return h, errorf(ErrProtocol, "HELLO reserved byte is 0x%02x", p[1])
	}
	return h, h.Validate()
}
