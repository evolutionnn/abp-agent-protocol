package frame

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

// code returns the ErrCode of an *Error, or fails the test.
func code(t *testing.T, err error) ErrCode {
	t.Helper()
	var fe *Error
	if !errors.As(err, &fe) {
		t.Fatalf("err = %v, want a *frame.Error", err)
	}
	return fe.Code
}

func TestHeaderRoundTrip(t *testing.T) {
	h := Header{Version: Version, Type: TypeTaskUpdate, Flags: FlagEndStream | 0x80, StreamID: MaxStreamID, Length: 16384}
	b := h.AppendTo(nil)
	if len(b) != HeaderLen {
		t.Fatalf("header is %d bytes", len(b))
	}
	got, err := ParseHeader(b, DefaultMaxFrameSize)
	if err != nil || got != h {
		t.Fatalf("ParseHeader = %+v, %v; want %+v", got, err, h)
	}
	if !got.Flags.Has(FlagEndStream) || got.Flags.Has(FlagAck) {
		t.Errorf("flags %s", got.Flags)
	}
}

func TestParseHeaderErrors(t *testing.T) {
	ok := Header{Version: Version, Type: TypeData, StreamID: 1, Length: 10}
	cases := []struct {
		name string
		mod  func(h *Header)
		max  uint32
		want ErrCode
	}{
		{"wrong version", func(h *Header) { h.Version = 2 }, DefaultMaxFrameSize, ErrUnsupportedVersion},
		{"reserved stream bit", func(h *Header) { h.StreamID |= 1 << 31 }, DefaultMaxFrameSize, ErrProtocol},
		{"length over max", func(h *Header) { h.Length = DefaultMaxFrameSize + 1 }, DefaultMaxFrameSize, ErrFrameSize},
		{"4 GB length", func(h *Header) { h.Length = 0xFFFFFFFF }, DefaultMaxFrameSize, ErrFrameSize},
	}
	for _, c := range cases {
		h := ok
		c.mod(&h)
		_, err := ParseHeader(h.AppendTo(nil), c.max)
		if got := code(t, err); got != c.want {
			t.Errorf("%s: code %s, want %s", c.name, got, c.want)
		}
	}
	if _, err := ParseHeader(make([]byte, 5), DefaultMaxFrameSize); code(t, err) != ErrFrameSize {
		t.Error("short header accepted")
	}
	// Exactly max is fine; unknown types are left to the connection.
	h := ok
	h.Length, h.Type = DefaultMaxFrameSize, Type(0x7f)
	if _, err := ParseHeader(h.AppendTo(nil), DefaultMaxFrameSize); err != nil {
		t.Errorf("length == max or unknown type rejected: %v", err)
	}
}

func TestCheckStream(t *testing.T) {
	conn := []Type{TypeHello, TypeCapabilities, TypePing, TypeGoAway}
	stream := []Type{TypeTaskRequest, TypeTaskUpdate, TypeData, TypeCancel, TypeRstStream}
	either := []Type{TypeWindowUpdate, TypeError, Type(0x7f)}
	check := func(ty Type, id uint32) error { return Header{Type: ty, StreamID: id}.CheckStream() }
	for _, ty := range conn {
		if check(ty, 0) != nil || check(ty, 1) == nil {
			t.Errorf("%s: must be on stream 0 only", ty)
		}
	}
	for _, ty := range stream {
		if check(ty, 0) == nil || check(ty, 2) != nil {
			t.Errorf("%s: must be on a non-zero stream", ty)
		}
	}
	for _, ty := range either {
		if check(ty, 0) != nil || check(ty, 3) != nil {
			t.Errorf("%s: must be allowed anywhere", ty)
		}
	}
}

func TestReadFrame(t *testing.T) {
	var buf bytes.Buffer
	if err := WriteFrame(&buf, TypeData, 0, 1, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(&buf, TypeData, FlagEndStream, 1, nil); err != nil {
		t.Fatal(err)
	}
	h, p, err := ReadFrame(&buf, DefaultMaxFrameSize)
	if err != nil || string(p) != "hello" || h.Flags != 0 {
		t.Fatalf("frame 1: %+v %q %v", h, p, err)
	}
	h, p, err = ReadFrame(&buf, DefaultMaxFrameSize)
	if err != nil || len(p) != 0 || !h.Flags.Has(FlagEndStream) {
		t.Fatalf("frame 2: %+v %q %v", h, p, err)
	}
	if _, _, err := ReadFrame(&buf, DefaultMaxFrameSize); !errors.Is(err, io.EOF) {
		t.Fatalf("at end: %v, want io.EOF", err)
	}

	full := AppendFrame(nil, TypeData, 0, 1, []byte("hello"))
	for _, cut := range []int{3, HeaderLen, HeaderLen + 2} {
		if _, _, err := ReadFrame(bytes.NewReader(full[:cut]), DefaultMaxFrameSize); !errors.Is(err, io.ErrUnexpectedEOF) {
			t.Errorf("truncated at %d: %v, want io.ErrUnexpectedEOF", cut, err)
		}
	}
}

// countingWriter records how many Write calls it gets.
type countingWriter struct {
	bytes.Buffer
	writes int
}

func (w *countingWriter) Write(p []byte) (int, error) { w.writes++; return w.Buffer.Write(p) }

func TestWriteFrameIsOneWrite(t *testing.T) {
	var w countingWriter
	if err := WriteFrame(&w, TypeData, 0, 1, make([]byte, 16384)); err != nil {
		t.Fatal(err)
	}
	if w.writes != 1 || w.Len() != HeaderLen+16384 {
		t.Fatalf("%d writes, %d bytes", w.writes, w.Len())
	}
	if err := WriteFrame(&w, TypeData, 0, 1<<31, nil); err == nil {
		t.Error("stream ID with the reserved bit was written")
	}
}

func TestHelloValidate(t *testing.T) {
	base := DefaultHello("a", CodecJSON)
	if err := base.Validate(); err != nil {
		t.Fatalf("defaults rejected: %v", err)
	}
	cases := []struct {
		name string
		mod  func(h *Hello)
		want ErrCode
	}{
		{"unknown codec", func(h *Hello) { h.Codec = 9 }, ErrUnsupportedCodec},
		{"frame below default", func(h *Hello) { h.MaxFrameSize = 16383 }, ErrProtocol},
		{"frame above limit", func(h *Hello) { h.MaxFrameSize = 1 << 24 }, ErrProtocol},
		{"stream window below default", func(h *Hello) { h.StreamWindow = 65535 }, ErrProtocol},
		{"conn window below default", func(h *Hello) { h.ConnWindow = 1000 }, ErrProtocol},
		{"stream window below 2×frame", func(h *Hello) { h.MaxFrameSize, h.StreamWindow, h.ConnWindow = 65536, 100000, 1<<20 }, ErrProtocol},
		{"conn window below 2×frame", func(h *Hello) { h.MaxFrameSize, h.StreamWindow, h.ConnWindow = 65536, 1<<20, 100000 }, ErrProtocol},
		{"window above 2^31-1", func(h *Hello) { h.StreamWindow = 1 << 31 }, ErrProtocol},
		{"max_streams below default", func(h *Hello) { h.MaxStreams = 99 }, ErrProtocol},
		{"agent_id too long", func(h *Hello) { h.AgentID = strings.Repeat("x", MaxAgentIDLen+1) }, ErrProtocol},
		{"agent_id not UTF-8", func(h *Hello) { h.AgentID = "\xff" }, ErrProtocol},
	}
	for _, c := range cases {
		h := base
		c.mod(&h)
		if got := code(t, h.Validate()); got != c.want {
			t.Errorf("%s: code %s, want %s", c.name, got, c.want)
		}
		// The same violation must be caught when parsing the wire form.
		if got := code(t, func() error { _, err := ParseHello(h.AppendTo(nil)); return err }()); got != c.want {
			t.Errorf("%s (parsed): code %s, want %s", c.name, got, c.want)
		}
	}
	big := Hello{Codec: CodecMsgPack, MaxFrameSize: 65536, StreamWindow: 131072, ConnWindow: 131072, MaxStreams: 1024, AgentID: "ağent-ü"}
	got, err := ParseHello(big.AppendTo(nil))
	if err != nil || got != big {
		t.Errorf("round trip: %+v, %v", got, err)
	}
}

func TestParseHelloMalformed(t *testing.T) {
	good := DefaultHello("agent", CodecMsgPack).AppendTo(nil)
	if _, err := ParseHello(good[:19]); code(t, err) != ErrFrameSize {
		t.Error("short HELLO accepted")
	}
	if _, err := ParseHello(append(append([]byte{}, good...), 'x')); code(t, err) != ErrFrameSize {
		t.Error("HELLO with trailing bytes accepted")
	}
	if _, err := ParseHello(good[:len(good)-1]); code(t, err) != ErrFrameSize {
		t.Error("HELLO with a cut agent_id accepted")
	}
	bad := append([]byte{}, good...)
	bad[1] = 1
	if _, err := ParseHello(bad); code(t, err) != ErrProtocol {
		t.Error("HELLO with a reserved byte set accepted")
	}
	// An unknown codec is reported as such even though the rest is fine,
	// so the peer gets UNSUPPORTED_CODEC rather than PROTOCOL.
	bad = append([]byte{}, good...)
	bad[0] = 7
	if _, err := ParseHello(bad); code(t, err) != ErrUnsupportedCodec {
		t.Error("unknown codec not reported")
	}
}

func TestControlFrameErrors(t *testing.T) {
	if _, err := ParseRstStream(make([]byte, 3)); code(t, err) != ErrFrameSize {
		t.Error("RST_STREAM of 3 bytes accepted")
	}
	if _, err := ParsePing(make([]byte, 9)); code(t, err) != ErrFrameSize {
		t.Error("PING of 9 bytes accepted")
	}
	if _, err := ParseWindowUpdate(make([]byte, 5)); code(t, err) != ErrFrameSize {
		t.Error("WINDOW_UPDATE of 5 bytes accepted")
	}
	if _, err := ParseWindowUpdate(WindowUpdatePayload(0)); code(t, err) != ErrProtocol {
		t.Error("WINDOW_UPDATE of 0 accepted")
	}
	if _, err := ParseWindowUpdate(WindowUpdatePayload(1 << 31)); code(t, err) != ErrProtocol {
		t.Error("WINDOW_UPDATE above 2^31-1 accepted")
	}
	if _, _, err := ParseError([]byte{0, 0}); code(t, err) != ErrFrameSize {
		t.Error("ERROR of 2 bytes accepted")
	}
	if _, _, err := ParseError([]byte{0, 0, 0, 1, 0xff}); code(t, err) != ErrProtocol {
		t.Error("ERROR with invalid UTF-8 accepted")
	}
	if _, err := ParseCancel([]byte{0xc3}); code(t, err) != ErrProtocol {
		t.Error("CANCEL with invalid UTF-8 accepted")
	}
	if _, _, err := ParseGoAway(make([]byte, 4)); code(t, err) != ErrFrameSize {
		t.Error("GOAWAY of 4 bytes accepted")
	}
	if _, _, err := ParseGoAway(GoAwayPayload(1<<31, 0)); code(t, err) != ErrProtocol {
		t.Error("GOAWAY with a reserved stream bit accepted")
	}
	// An ERROR with no message is legal.
	if c, m, err := ParseError(ErrorPayload(ErrInternal, "")); c != ErrInternal || m != "" || err != nil {
		t.Errorf("empty ERROR message: %s %q %v", c, m, err)
	}
}

func TestReasonTruncation(t *testing.T) {
	long := strings.Repeat("ç", MaxReasonLen) // 2 bytes each
	p := CancelPayload(long)
	if len(p) > MaxReasonLen {
		t.Fatalf("reason is %d bytes", len(p))
	}
	if _, err := ParseCancel(p); err != nil {
		t.Fatalf("truncation split a UTF-8 sequence: %v", err)
	}
	if _, m, err := ParseError(ErrorPayload(ErrInternal, "bad\xffbyte")); err != nil || !strings.Contains(m, "bad") {
		t.Errorf("invalid UTF-8 message was not repaired: %q %v", m, err)
	}
}

func TestStrings(t *testing.T) {
	for ty, name := range typeNames {
		if ty.String() != name || !ty.Known() {
			t.Errorf("%d: %s", ty, ty)
		}
	}
	if Type(0x7f).Known() || !strings.HasPrefix(Type(0x7f).String(), "UNKNOWN") {
		t.Error("unknown type")
	}
	if ErrUnsupportedCodec.String() != "UNSUPPORTED_CODEC" || ErrCode(99).String() != "UNKNOWN_ERROR(99)" {
		t.Error("error code names")
	}
	if (FlagEndStream|FlagAck).String() != "END_STREAM|ACK" || Flags(0).String() != "0" {
		t.Error("flag names")
	}
	if !TypeTaskUpdate.UsesCredit() || TypeTaskRequest.UsesCredit() || !TypeData.UsesCredit() {
		t.Error("credit rules (§3.5)")
	}
	if !TypeCapabilities.UsesCodec() || TypeError.UsesCodec() || TypeHello.UsesCodec() {
		t.Error("codec rules (§3.2)")
	}
	if !ClientInitiated(1) || ClientInitiated(2) {
		t.Error("odd IDs are the client's")
	}
}
