package frame

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// FuzzReadFrame: arbitrary bytes never panic, a returned payload always
// matches its header, and nothing larger than maxSize is ever allocated
// (§5, Fuzz).
func FuzzReadFrame(f *testing.F) {
	for _, g := range golden {
		f.Add(g.build())
	}
	f.Add([]byte{1, 5, 0, 0, 0, 0, 1, 0xff, 0xff, 0xff, 0xff}) // 4 GB length
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, in []byte) {
		const maxSize = 1024
		r := bytes.NewReader(in)
		for {
			h, p, err := ReadFrame(r, maxSize)
			if err != nil {
				var fe *Error
				if !errors.As(err, &fe) && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("unexpected error type %T: %v", err, err)
				}
				return
			}
			if h.Length > maxSize || uint32(len(p)) != h.Length {
				t.Fatalf("header length %d, payload %d, max %d", h.Length, len(p), maxSize)
			}
			_ = h.CheckStream()
		}
	})
}

// FuzzHello: arbitrary payloads never panic, and anything ParseHello
// accepts re-encodes to the same bytes and passes Validate.
func FuzzHello(f *testing.F) {
	f.Add(DefaultHello("agent-a", CodecMsgPack).AppendTo(nil))
	f.Add(Hello{Codec: CodecJSON, MaxFrameSize: 65536, StreamWindow: 1 << 20, ConnWindow: 3 << 20, MaxStreams: 1024, AgentID: "b"}.AppendTo(nil))
	f.Add(make([]byte, 20))
	f.Fuzz(func(t *testing.T, p []byte) {
		h, err := ParseHello(p)
		if err != nil {
			var fe *Error
			if !errors.As(err, &fe) {
				t.Fatalf("error is %T, want *frame.Error", err)
			}
			return
		}
		if err := h.Validate(); err != nil {
			t.Fatalf("accepted HELLO fails Validate: %v", err)
		}
		if out := h.AppendTo(nil); !bytes.Equal(out, p) {
			t.Fatalf("re-encoded %x, input %x", out, p)
		}
	})
}

// FuzzControl: the fixed-layout control parsers never panic.
func FuzzControl(f *testing.F) {
	f.Add([]byte{0, 0, 0, 1})
	f.Add([]byte{0xff, 0xff, 0xff, 0xff, 0xc3})
	f.Fuzz(func(t *testing.T, p []byte) {
		ParseCancel(p)
		ParseRstStream(p)
		ParsePing(p)
		ParseWindowUpdate(p)
		ParseError(p)
		ParseGoAway(p)
	})
}
