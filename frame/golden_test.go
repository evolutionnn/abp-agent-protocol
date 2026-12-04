package frame

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
)

// Golden vectors (§3.9). These exact bytes go into spec/PROTOCOL.md, so the
// spec and the code cannot drift apart. If a test here fails, either the
// code broke the wire format or the spec must change with it.
var golden = []struct {
	name  string
	hex   string
	build func() []byte
	check func(t *testing.T, h Header, p []byte)
}{
	{
		name: "client HELLO, msgpack, defaults, agent-a",
		hex: "01 01 00 00000000 0000001b" +
			" 00 00 00004000 00010000 00010000 00000064 0007 6167656e742d61",
		build: func() []byte {
			return AppendFrame(nil, TypeHello, 0, 0, DefaultHello("agent-a", CodecMsgPack).AppendTo(nil))
		},
		check: func(t *testing.T, h Header, p []byte) {
			got, err := ParseHello(p)
			if err != nil || got != DefaultHello("agent-a", CodecMsgPack) {
				t.Errorf("ParseHello = %+v, %v", got, err)
			}
		},
	},
	{
		name: "server HELLO+ACK, benchmark windows, agent-b",
		hex: "01 01 02 00000000 0000001b" +
			" 00 00 00004000 00100000 00300000 00000400 0007 6167656e742d62",
		build: func() []byte {
			hello := Hello{Codec: CodecMsgPack, MaxFrameSize: 16384, StreamWindow: 1 << 20,
				ConnWindow: 3 << 20, MaxStreams: 1024, AgentID: "agent-b"}
			return AppendFrame(nil, TypeHello, FlagAck, 0, hello.AppendTo(nil))
		},
		check: func(t *testing.T, h Header, p []byte) {
			got, err := ParseHello(p)
			if err != nil || got.ConnWindow != 3<<20 || got.MaxStreams != 1024 || !h.Flags.Has(FlagAck) {
				t.Errorf("ParseHello = %+v, %v", got, err)
			}
		},
	},
	{
		name: "DATA, stream 3, END_STREAM, \"abc\"",
		hex:  "01 05 01 00000003 00000003 616263",
		build: func() []byte {
			return AppendFrame(nil, TypeData, FlagEndStream, 3, []byte("abc"))
		},
		check: func(t *testing.T, h Header, p []byte) {
			if string(p) != "abc" || !h.Flags.Has(FlagEndStream) {
				t.Errorf("DATA = %q, flags %s", p, h.Flags)
			}
		},
	},
	{
		name: "CANCEL, stream 9, reason \"user\"",
		hex:  "01 06 00 00000009 00000004 75736572",
		build: func() []byte {
			return AppendFrame(nil, TypeCancel, 0, 9, CancelPayload("user"))
		},
		check: func(t *testing.T, h Header, p []byte) {
			if r, err := ParseCancel(p); r != "user" || err != nil {
				t.Errorf("ParseCancel = %q, %v", r, err)
			}
		},
	},
	{
		name: "RST_STREAM, stream 5, CANCELLED",
		hex:  "01 07 00 00000005 00000004 00000006",
		build: func() []byte {
			return AppendFrame(nil, TypeRstStream, 0, 5, RstStreamPayload(ErrCancelled))
		},
		check: func(t *testing.T, h Header, p []byte) {
			if c, err := ParseRstStream(p); c != ErrCancelled || err != nil {
				t.Errorf("ParseRstStream = %s, %v", c, err)
			}
		},
	},
	{
		name: "PING ACK",
		hex:  "01 08 02 00000000 00000008 0102030405060708",
		build: func() []byte {
			return AppendFrame(nil, TypePing, FlagAck, 0, []byte{1, 2, 3, 4, 5, 6, 7, 8})
		},
		check: func(t *testing.T, h Header, p []byte) {
			if d, err := ParsePing(p); d != [8]byte{1, 2, 3, 4, 5, 6, 7, 8} || err != nil {
				t.Errorf("ParsePing = %x, %v", d, err)
			}
		},
	},
	{
		name: "WINDOW_UPDATE, connection, +32768",
		hex:  "01 09 00 00000000 00000004 00008000",
		build: func() []byte {
			return AppendFrame(nil, TypeWindowUpdate, 0, 0, WindowUpdatePayload(32768))
		},
		check: func(t *testing.T, h Header, p []byte) {
			if inc, err := ParseWindowUpdate(p); inc != 32768 || err != nil {
				t.Errorf("ParseWindowUpdate = %d, %v", inc, err)
			}
		},
	},
	{
		name: "ERROR, connection, UNSUPPORTED_VERSION \"v2\"",
		hex:  "01 0a 00 00000000 00000006 00000009 7632",
		build: func() []byte {
			return AppendFrame(nil, TypeError, 0, 0, ErrorPayload(ErrUnsupportedVersion, "v2"))
		},
		check: func(t *testing.T, h Header, p []byte) {
			if c, m, err := ParseError(p); c != ErrUnsupportedVersion || m != "v2" || err != nil {
				t.Errorf("ParseError = %s %q, %v", c, m, err)
			}
		},
	},
	{
		name: "GOAWAY, last stream 7, NO_ERROR",
		hex:  "01 0b 00 00000000 00000008 00000007 00000000",
		build: func() []byte {
			return AppendFrame(nil, TypeGoAway, 0, 0, GoAwayPayload(7, ErrNoError))
		},
		check: func(t *testing.T, h Header, p []byte) {
			if last, c, err := ParseGoAway(p); last != 7 || c != ErrNoError || err != nil {
				t.Errorf("ParseGoAway = %d %s, %v", last, c, err)
			}
		},
	},
}

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestGolden(t *testing.T) {
	for _, g := range golden {
		t.Run(g.name, func(t *testing.T) {
			want := unhex(t, g.hex)
			if got := g.build(); !bytes.Equal(got, want) {
				t.Fatalf("encoded\n got %x\nwant %x", got, want)
			}
			h, p, err := ReadFrame(bytes.NewReader(want), DefaultMaxFrameSize)
			if err != nil {
				t.Fatal(err)
			}
			if err := h.CheckStream(); err != nil {
				t.Fatal(err)
			}
			g.check(t, h, p)
		})
	}
}
