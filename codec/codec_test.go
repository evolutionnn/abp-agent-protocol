package codec

import (
	"bytes"
	"encoding/hex"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

var codecs = []Codec{MsgPack, JSON}

func roundTrip[T any](t *testing.T, c Codec, in T) T {
	t.Helper()
	b, err := c.Marshal(in)
	if err != nil {
		t.Fatalf("%s marshal %T: %v", c.ID(), in, err)
	}
	var out T
	if err := Unmarshal(c, b, &out); err != nil {
		t.Fatalf("%s unmarshal %T: %v", c.ID(), in, err)
	}
	return out
}

func TestRoundTrip(t *testing.T) {
	req := frame.TaskRequest{
		Skill: "generate", Priority: 2, BodyLen: 1 << 20, DeadlineMS: 1500,
		Params: frame.Params{Size: 1024, Kind: "binary", Bin: []byte{0, 1, 255}, Tokens: 50, TokenDelayMS: 20, Steps: 4, StepDelayMS: 7},
	}
	upd := frame.TaskUpdate{Seq: 7, Progress: 100, Text: "agent ", BodyLen: 99, RelatedStream: 5}
	caps := frame.Capabilities{Skills: []frame.SkillInfo{{Name: "echo", Desc: "returns the payload"}, {Name: "blob", Desc: "bytes", ParamsSchema: "{}"}}}
	for _, c := range codecs {
		if got := roundTrip(t, c, req); !reflect.DeepEqual(got, req) {
			t.Errorf("%s TaskRequest: %+v", c.ID(), got)
		}
		if got := roundTrip(t, c, upd); !reflect.DeepEqual(got, upd) {
			t.Errorf("%s TaskUpdate: %+v", c.ID(), got)
		}
		if got := roundTrip(t, c, caps); !reflect.DeepEqual(got, caps) {
			t.Errorf("%s Capabilities: %+v", c.ID(), got)
		}
	}
}

// TestMsgPackGolden pins the MessagePack bytes of two head frames. Field
// order is part of the protocol (structs are arrays), so a change here is a
// wire-format change. Both vectors were derived by hand from the
// MessagePack spec.
func TestMsgPackGolden(t *testing.T) {
	cases := []struct {
		name string
		v    any
		hex  string
	}{
		{
			// array(6): seq 1, progress 2, text "agent ", bin nil, body_len 0, related_stream 0
			"TaskUpdate token", frame.TaskUpdate{Seq: 1, Progress: 2, Text: "agent "},
			"96 01 02 a6 6167656e7420 c0 00 00",
		},
		{
			// array(5): skill "echo", priority 5,
			//   params array(8): size 0, kind "", text "hi", bin nil, 0, 0, 0, 0
			// body_len 0, deadline_ms 0
			"TaskRequest echo", frame.TaskRequest{Skill: "echo", Priority: 5, Params: frame.Params{Text: "hi"}},
			"95 a4 6563686f 05 98 00 a0 a2 6869 c0 00 00 00 00 00 00",
		},
	}
	for _, c := range cases {
		got, err := MsgPack.Marshal(c.v)
		if err != nil {
			t.Fatal(err)
		}
		want, _ := hex.DecodeString(strings.ReplaceAll(c.hex, " ", ""))
		if !bytes.Equal(got, want) {
			t.Errorf("%s:\n got %x\nwant %x", c.name, got, want)
		}
	}
}

// TestCompactness checks the reason MessagePack is the default: no field
// names on the wire. A one-token update is a handful of bytes in
// MessagePack and several times that in JSON.
func TestCompactness(t *testing.T) {
	upd := frame.TaskUpdate{Seq: 12, Progress: 24, Text: "agent "}
	mp, _ := MsgPack.Marshal(upd)
	js, _ := JSON.Marshal(upd)
	t.Logf("one-token update: msgpack %d bytes, json %d bytes (%s)", len(mp), len(js), js)
	if len(mp) > 16 || len(js) < 2*len(mp) {
		t.Errorf("msgpack %d bytes, json %d bytes", len(mp), len(js))
	}
	// Large integers must still use the compact form that fits.
	big, _ := MsgPack.Marshal(frame.TaskUpdate{Seq: 300, BodyLen: 70000})
	if len(big) > 16 {
		t.Errorf("update with seq 300 and body_len 70000 is %d bytes", len(big))
	}
}

// TestInlineMaxFits checks §3.4: an inline payload of InlineMax bytes,
// binary (the worst case: base64 in JSON), always fits in a default frame
// with either codec.
func TestInlineMaxFits(t *testing.T) {
	bin := bytes.Repeat([]byte{0xff}, frame.InlineMax)
	heads := []any{
		frame.TaskUpdate{Seq: 1 << 30, Progress: 100, Bin: bin, BodyLen: 1 << 30, RelatedStream: frame.MaxStreamID},
		frame.TaskRequest{Skill: "echo", Priority: 7, Params: frame.Params{Size: 1 << 30, Kind: "binary", Bin: bin}, DeadlineMS: 1 << 30},
	}
	for _, c := range codecs {
		for _, h := range heads {
			b, err := MarshalHead(c, h, frame.DefaultMaxFrameSize)
			if err != nil {
				t.Errorf("%s %T: %v", c.ID(), h, err)
			}
			t.Logf("%s %T with %d B inline: %d bytes", c.ID(), h, frame.InlineMax, len(b))
		}
	}
}

func TestMarshalHeadTooBig(t *testing.T) {
	for _, c := range codecs {
		_, err := MarshalHead(c, frame.TaskUpdate{Bin: make([]byte, 20000)}, frame.DefaultMaxFrameSize)
		if err == nil {
			t.Errorf("%s: a 20 KB head frame was accepted", c.ID())
		}
	}
}

func TestUnmarshalMalformed(t *testing.T) {
	for _, c := range codecs {
		var u frame.TaskUpdate
		err := Unmarshal(c, []byte{0xc1, '{', 0xff}, &u)
		var fe *frame.Error
		if !errors.As(err, &fe) || fe.Code != frame.ErrProtocol {
			t.Errorf("%s: err = %v, want a PROTOCOL frame.Error", c.ID(), err)
		}
	}
}

func TestFor(t *testing.T) {
	for _, c := range codecs {
		got, err := For(c.ID())
		if err != nil || got.ID() != c.ID() {
			t.Errorf("For(%s) = %v, %v", c.ID(), got, err)
		}
	}
	_, err := For(9)
	var fe *frame.Error
	if !errors.As(err, &fe) || fe.Code != frame.ErrUnsupportedCodec {
		t.Errorf("For(9): %v, want UNSUPPORTED_CODEC", err)
	}
}

// TestMarshalDoesNotAlias checks that a pooled buffer is never shared
// between results.
func TestMarshalDoesNotAlias(t *testing.T) {
	a, _ := MsgPack.Marshal(frame.TaskUpdate{Seq: 1, Text: "first"})
	keep := bytes.Clone(a)
	MsgPack.Marshal(frame.TaskUpdate{Seq: 2, Text: "second"})
	if !bytes.Equal(a, keep) {
		t.Fatal("a later Marshal overwrote an earlier result")
	}
}
