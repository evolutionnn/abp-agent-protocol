package frame

import (
	"errors"
	"io"
	"math"
)

// AppendFrame appends a complete frame (header and payload) to b. The
// header's Length is len(payload).
func AppendFrame(b []byte, t Type, f Flags, streamID uint32, payload []byte) []byte {
	b = Header{Version: Version, Type: t, Flags: f, StreamID: streamID, Length: uint32(len(payload))}.AppendTo(b)
	return append(b, payload...)
}

// WriteFrame writes one frame with a single Write call. The connection's
// writer must hand the kernel one frame per Write, so that a large body never
// commits more than one frame ahead of an urgent one (§4.3).
func WriteFrame(w io.Writer, t Type, f Flags, streamID uint32, payload []byte) error {
	if len(payload) > math.MaxUint32 {
		return errors.New("abp: payload too large for one frame")
	}
	if streamID&streamIDReserved != 0 {
		return errors.New("abp: stream ID uses the reserved bit")
	}
	buf := make([]byte, 0, HeaderLen+len(payload))
	_, err := w.Write(AppendFrame(buf, t, f, streamID, payload))
	return err
}

// ReadFrame reads one frame. It validates the header with ParseHeader, so a
// frame longer than maxSize is rejected before its payload is allocated.
//
// It returns io.EOF if r ends cleanly before a frame starts, and
// io.ErrUnexpectedEOF if r ends inside a frame. A malformed header is an
// *Error carrying the code to send to the peer.
//
// v1 allocates a new payload buffer for every frame (§4.2).
func ReadFrame(r io.Reader, maxSize uint32) (Header, []byte, error) {
	var hb [HeaderLen]byte
	if _, err := io.ReadFull(r, hb[:]); err != nil {
		return Header{}, nil, err
	}
	h, err := ParseHeader(hb[:], maxSize)
	if err != nil {
		return h, nil, err
	}
	payload := make([]byte, h.Length)
	if _, err := io.ReadFull(r, payload); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return h, nil, err
	}
	return h, payload, nil
}
