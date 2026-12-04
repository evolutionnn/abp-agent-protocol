package frame

import "encoding/binary"

// HeaderLen is the size of the frame header in bytes (§3.1).
const HeaderLen = 11

// Limits from the spec defaults (§3.3).
const (
	// DefaultMaxFrameSize is the largest payload a side accepts until the
	// peer's HELLO says otherwise. It is also the DATA chunk size.
	DefaultMaxFrameSize uint32 = 16384
	// MaxFrameSizeLimit is the largest max_frame_size a HELLO may declare,
	// the same ceiling as HTTP/2 (2^24 - 1).
	MaxFrameSizeLimit uint32 = 1<<24 - 1
	// streamIDReserved is the top bit of the stream ID, which must be 0.
	streamIDReserved uint32 = 1 << 31
	// MaxStreamID is the largest valid stream ID (31 bits).
	MaxStreamID uint32 = streamIDReserved - 1
)

// Header is the 11-byte frame header, big-endian:
//
//	Version(1) Type(1) Flags(1) StreamID(4) Length(4)
type Header struct {
	Version  uint8
	Type     Type
	Flags    Flags
	StreamID uint32
	Length   uint32
}

// AppendTo appends the encoded header to b.
func (h Header) AppendTo(b []byte) []byte {
	b = append(b, h.Version, uint8(h.Type), uint8(h.Flags))
	b = binary.BigEndian.AppendUint32(b, h.StreamID)
	return binary.BigEndian.AppendUint32(b, h.Length)
}

// ParseHeader decodes a header from the first HeaderLen bytes of b and
// checks it against the receiver's maxSize. It returns an *Error for:
//   - a version other than Version (UNSUPPORTED_VERSION),
//   - a stream ID with the reserved top bit set (PROTOCOL),
//   - a length above maxSize (FRAME_SIZE), which also stops a corrupt
//     header from causing a huge allocation.
//
// Unknown frame types are not rejected here; the connection decides what
// to do with them. Reserved flag bits are ignored, as the spec requires.
func ParseHeader(b []byte, maxSize uint32) (Header, error) {
	if len(b) < HeaderLen {
		return Header{}, errorf(ErrFrameSize, "header is %d bytes, want %d", len(b), HeaderLen)
	}
	h := Header{
		Version:  b[0],
		Type:     Type(b[1]),
		Flags:    Flags(b[2]),
		StreamID: binary.BigEndian.Uint32(b[3:7]),
		Length:   binary.BigEndian.Uint32(b[7:11]),
	}
	if h.Version != Version {
		return h, errorf(ErrUnsupportedVersion, "version 0x%02x, this side speaks 0x%02x", h.Version, Version)
	}
	if h.StreamID&streamIDReserved != 0 {
		return h, errorf(ErrProtocol, "reserved bit set in stream ID 0x%08x", h.StreamID)
	}
	if h.Length > maxSize {
		return h, errorf(ErrFrameSize, "%s frame of %d bytes exceeds max_frame_size %d", h.Type, h.Length, maxSize)
	}
	return h, nil
}

// CheckStream checks that a known frame type is on the kind of stream it
// belongs to (§3.1, §3.2): connection-level frames on stream 0, stream
// frames on a non-zero stream. WINDOW_UPDATE and ERROR may be on either.
// Unknown types pass.
func (h Header) CheckStream() error {
	switch h.Type {
	case TypeHello, TypeCapabilities, TypePing, TypeGoAway:
		if h.StreamID != 0 {
			return errorf(ErrProtocol, "%s on stream %d, must be on stream 0", h.Type, h.StreamID)
		}
	case TypeTaskRequest, TypeTaskUpdate, TypeData, TypeCancel, TypeRstStream:
		if h.StreamID == 0 {
			return errorf(ErrProtocol, "%s on stream 0", h.Type)
		}
	}
	return nil
}

// ClientInitiated reports whether a stream ID belongs to the client (odd)
// rather than the server (even).
func ClientInitiated(streamID uint32) bool { return streamID%2 == 1 }
