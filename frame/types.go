// Package frame is ABP's wire format: the 11-byte frame header, the
// fixed-layout HELLO and control frames, and the payload structs of the head
// frames (IMPLEMENTATION_PLAN.md §3, §4.2).
//
// It is a pure codec with no connection state. The payload structs only
// declare their fields; encoding them with MessagePack or JSON is the job of
// the codec package.
package frame

import "fmt"

// Version is the protocol version this package speaks.
const Version uint8 = 0x01

// Type is a frame type (§3.2).
type Type uint8

const (
	TypeHello        Type = 0x01
	TypeCapabilities Type = 0x02
	TypeTaskRequest  Type = 0x03
	TypeTaskUpdate   Type = 0x04
	TypeData         Type = 0x05
	TypeCancel       Type = 0x06
	TypeRstStream    Type = 0x07
	TypePing         Type = 0x08
	TypeWindowUpdate Type = 0x09
	TypeError        Type = 0x0A
	TypeGoAway       Type = 0x0B // stretch goal
)

var typeNames = map[Type]string{
	TypeHello:        "HELLO",
	TypeCapabilities: "CAPABILITIES",
	TypeTaskRequest:  "TASK_REQUEST",
	TypeTaskUpdate:   "TASK_UPDATE",
	TypeData:         "DATA",
	TypeCancel:       "CANCEL",
	TypeRstStream:    "RST_STREAM",
	TypePing:         "PING",
	TypeWindowUpdate: "WINDOW_UPDATE",
	TypeError:        "ERROR",
	TypeGoAway:       "GOAWAY",
}

func (t Type) String() string {
	if s, ok := typeNames[t]; ok {
		return s
	}
	return fmt.Sprintf("UNKNOWN_TYPE(0x%02x)", uint8(t))
}

// Known reports whether t is a frame type defined by this version.
func (t Type) Known() bool { _, ok := typeNames[t]; return ok }

// UsesCodec reports whether the payload of t is encoded with the sender's
// declared codec. Every other frame has a fixed binary layout (§3.2).
func (t Type) UsesCodec() bool {
	return t == TypeCapabilities || t == TypeTaskRequest || t == TypeTaskUpdate
}

// UsesCredit reports whether the payload of t counts against the flow
// control windows (§3.5).
func (t Type) UsesCredit() bool { return t == TypeTaskUpdate || t == TypeData }

// Flags is the frame header's flag byte.
type Flags uint8

const (
	// FlagEndStream marks the last frame a side sends on a stream.
	FlagEndStream Flags = 0x01
	// FlagAck marks the server's HELLO and a PING reply.
	FlagAck Flags = 0x02

	// knownFlags are the bits this version defines. Senders leave the
	// others 0 and receivers ignore them.
	knownFlags = FlagEndStream | FlagAck
)

// Has reports whether all bits of f2 are set in f.
func (f Flags) Has(f2 Flags) bool { return f&f2 == f2 }

func (f Flags) String() string {
	s := ""
	if f.Has(FlagEndStream) {
		s += "|END_STREAM"
	}
	if f.Has(FlagAck) {
		s += "|ACK"
	}
	if rest := f &^ knownFlags; rest != 0 {
		s += fmt.Sprintf("|0x%02x", uint8(rest))
	}
	if s == "" {
		return "0"
	}
	return s[1:]
}

// ErrCode is an error code carried by RST_STREAM, ERROR and GOAWAY. The
// values are numbered in the order of the plan's list (docs/KARARLAR.md,
// K3).
type ErrCode uint32

const (
	ErrNoError            ErrCode = 0
	ErrProtocol           ErrCode = 1
	ErrFlowControl        ErrCode = 2
	ErrFrameSize          ErrCode = 3
	ErrStreamClosed       ErrCode = 4
	ErrRefusedStream      ErrCode = 5
	ErrCancelled          ErrCode = 6
	ErrUnknownSkill       ErrCode = 7
	ErrInternal           ErrCode = 8
	ErrUnsupportedVersion ErrCode = 9
	ErrUnsupportedCodec   ErrCode = 10
)

var errCodeNames = [...]string{
	"NO_ERROR", "PROTOCOL", "FLOW_CONTROL", "FRAME_SIZE", "STREAM_CLOSED",
	"REFUSED_STREAM", "CANCELLED", "UNKNOWN_SKILL", "INTERNAL",
	"UNSUPPORTED_VERSION", "UNSUPPORTED_CODEC",
}

func (c ErrCode) String() string {
	if int(c) < len(errCodeNames) {
		return errCodeNames[c]
	}
	return fmt.Sprintf("UNKNOWN_ERROR(%d)", uint32(c))
}

// Error is a protocol violation, with the code the receiver should send to
// the peer. Functions in this package return it for every malformed input.
type Error struct {
	Code ErrCode
	Msg  string
}

func (e *Error) Error() string { return "abp " + e.Code.String() + ": " + e.Msg }

func errorf(code ErrCode, format string, args ...any) *Error {
	return &Error{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// Codec identifies a payload encoding, as declared in HELLO (§3.3).
type Codec uint8

const (
	CodecMsgPack Codec = 0
	CodecJSON    Codec = 1
)

func (c Codec) String() string {
	switch c {
	case CodecMsgPack:
		return "msgpack"
	case CodecJSON:
		return "json"
	}
	return fmt.Sprintf("UNKNOWN_CODEC(%d)", uint8(c))
}

// Known reports whether c is a codec this version defines.
func (c Codec) Known() bool { return c == CodecMsgPack || c == CodecJSON }

// Priority levels for TASK_REQUEST (§4.3): 0 is the most urgent.
const (
	MaxPriority uint8 = 7
	// DefaultPriority is used when a task does not say (docs/KARARLAR.md, K4).
	DefaultPriority uint8 = 5
)
