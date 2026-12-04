// Package codec encodes the payloads of ABP's codec-encoded frames
// (CAPABILITIES, TASK_REQUEST, TASK_UPDATE) with MessagePack or JSON
// (IMPLEMENTATION_PLAN.md §3.2, §4.2).
//
// Each side declares in its HELLO the codec it uses for everything it
// sends, and every implementation decodes both. A connection therefore keeps
// two codecs: its own for sending and the peer's for receiving.
//
// The switch exists for the codec ablation (§4.7, Exp 6): it separates how
// much of ABP's gain comes from the framing and how much from replacing JSON
// with MessagePack.
package codec

import (
	"bytes"
	"encoding/json"
	"fmt"
	"sync"

	"github.com/vmihailenco/msgpack/v5"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Codec encodes and decodes payload structs.
type Codec interface {
	// ID is the value declared in HELLO.
	ID() frame.Codec
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

var (
	// MsgPack is ABP's default codec. Structs tagged `msgpack:",as_array"`
	// are encoded as arrays, so field names never go on the wire, and
	// integers use the smallest encoding that fits.
	MsgPack Codec = msgpackCodec{}
	// JSON encodes structs as objects with their field names, like the
	// HTTP baseline.
	JSON Codec = jsonCodec{}
)

// For returns the codec for a HELLO codec ID. An unknown ID is an
// UNSUPPORTED_CODEC error.
func For(id frame.Codec) (Codec, error) {
	switch id {
	case frame.CodecMsgPack:
		return MsgPack, nil
	case frame.CodecJSON:
		return JSON, nil
	}
	return nil, &frame.Error{Code: frame.ErrUnsupportedCodec, Msg: fmt.Sprintf("codec %d", uint8(id))}
}

// MarshalHead encodes a head frame payload and checks that it fits in one
// frame of maxFrameSize. A head frame is never split (§3.4): a payload that
// does not fit is the caller's error, typically data that should have gone
// in a DATA body.
func MarshalHead(c Codec, v any, maxFrameSize uint32) ([]byte, error) {
	b, err := c.Marshal(v)
	if err != nil {
		return nil, err
	}
	if uint32(len(b)) > maxFrameSize {
		return nil, fmt.Errorf("abp: encoded %T is %d bytes, max_frame_size is %d; send large data as a DATA body", v, len(b), maxFrameSize)
	}
	return b, nil
}

// Unmarshal decodes a payload received from the peer. A malformed payload
// is a PROTOCOL error, so the connection can reset the stream with the
// right code.
func Unmarshal(c Codec, data []byte, v any) error {
	if err := c.Unmarshal(data, v); err != nil {
		return &frame.Error{Code: frame.ErrProtocol, Msg: fmt.Sprintf("bad %s %T payload: %v", c.ID(), v, err)}
	}
	return nil
}

type msgpackCodec struct{}

func (msgpackCodec) ID() frame.Codec { return frame.CodecMsgPack }

var encPool = sync.Pool{New: func() any {
	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	enc.UseCompactInts(true)
	return &pooledEncoder{buf: &buf, enc: enc}
}}

type pooledEncoder struct {
	buf *bytes.Buffer
	enc *msgpack.Encoder
}

func (msgpackCodec) Marshal(v any) ([]byte, error) {
	pe := encPool.Get().(*pooledEncoder)
	defer func() {
		// Don't keep a buffer that grew for one unusually large value.
		if pe.buf.Cap() <= 64<<10 {
			encPool.Put(pe)
		}
	}()
	pe.buf.Reset()
	if err := pe.enc.Encode(v); err != nil {
		return nil, err
	}
	return bytes.Clone(pe.buf.Bytes()), nil
}

func (msgpackCodec) Unmarshal(data []byte, v any) error { return msgpack.Unmarshal(data, v) }

type jsonCodec struct{}

func (jsonCodec) ID() frame.Codec                    { return frame.CodecJSON }
func (jsonCodec) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (jsonCodec) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
