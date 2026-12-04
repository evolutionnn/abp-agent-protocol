package frame

import (
	"encoding/binary"
	"unicode/utf8"
)

// Control frames have fixed binary layouts, never codec-encoded, so they can
// be read before either side knows the peer's codec (§3.2). Each Parse
// function returns FRAME_SIZE for a payload of the wrong length and PROTOCOL
// for an invalid value.

// MaxReasonLen bounds the UTF-8 text in CANCEL and ERROR so the frame fits
// in a default frame.
const MaxReasonLen = 1024

// CancelPayload encodes a CANCEL payload: an optional UTF-8 reason.
func CancelPayload(reason string) []byte { return []byte(truncate(reason)) }

// ParseCancel decodes a CANCEL payload.
func ParseCancel(p []byte) (reason string, err error) {
	if !utf8.Valid(p) {
		return "", errorf(ErrProtocol, "CANCEL reason is not valid UTF-8")
	}
	return string(p), nil
}

// RstStreamPayload encodes a RST_STREAM payload: a u32 error code.
func RstStreamPayload(code ErrCode) []byte {
	return binary.BigEndian.AppendUint32(nil, uint32(code))
}

// ParseRstStream decodes a RST_STREAM payload.
func ParseRstStream(p []byte) (ErrCode, error) {
	if len(p) != 4 {
		return 0, errorf(ErrFrameSize, "RST_STREAM payload is %d bytes, want 4", len(p))
	}
	return ErrCode(binary.BigEndian.Uint32(p)), nil
}

// PingLen is the size of a PING payload.
const PingLen = 8

// ParsePing checks a PING payload: 8 opaque bytes, echoed by the ACK.
func ParsePing(p []byte) ([PingLen]byte, error) {
	var data [PingLen]byte
	if len(p) != PingLen {
		return data, errorf(ErrFrameSize, "PING payload is %d bytes, want %d", len(p), PingLen)
	}
	copy(data[:], p)
	return data, nil
}

// WindowUpdatePayload encodes a WINDOW_UPDATE payload: a u32 increment.
func WindowUpdatePayload(increment uint32) []byte {
	return binary.BigEndian.AppendUint32(nil, increment)
}

// ParseWindowUpdate decodes a WINDOW_UPDATE payload. An increment of 0, or
// one with the top bit set, is PROTOCOL, as in HTTP/2: windows never exceed
// 2^31 - 1.
func ParseWindowUpdate(p []byte) (uint32, error) {
	if len(p) != 4 {
		return 0, errorf(ErrFrameSize, "WINDOW_UPDATE payload is %d bytes, want 4", len(p))
	}
	inc := binary.BigEndian.Uint32(p)
	if inc == 0 || inc > MaxWindow {
		return 0, errorf(ErrProtocol, "WINDOW_UPDATE increment %d outside 1..%d", inc, MaxWindow)
	}
	return inc, nil
}

// ErrorPayload encodes an ERROR payload: a u32 code, then an optional UTF-8
// message.
func ErrorPayload(code ErrCode, msg string) []byte {
	b := binary.BigEndian.AppendUint32(nil, uint32(code))
	return append(b, truncate(msg)...)
}

// ParseError decodes an ERROR payload.
func ParseError(p []byte) (ErrCode, string, error) {
	if len(p) < 4 {
		return 0, "", errorf(ErrFrameSize, "ERROR payload is %d bytes, at least 4 needed", len(p))
	}
	if !utf8.Valid(p[4:]) {
		return 0, "", errorf(ErrProtocol, "ERROR message is not valid UTF-8")
	}
	return ErrCode(binary.BigEndian.Uint32(p)), string(p[4:]), nil
}

// GoAwayPayload encodes a GOAWAY payload: u32 last stream ID, u32 code.
func GoAwayPayload(lastStreamID uint32, code ErrCode) []byte {
	b := binary.BigEndian.AppendUint32(nil, lastStreamID)
	return binary.BigEndian.AppendUint32(b, uint32(code))
}

// ParseGoAway decodes a GOAWAY payload.
func ParseGoAway(p []byte) (lastStreamID uint32, code ErrCode, err error) {
	if len(p) != 8 {
		return 0, 0, errorf(ErrFrameSize, "GOAWAY payload is %d bytes, want 8", len(p))
	}
	last := binary.BigEndian.Uint32(p)
	if last&streamIDReserved != 0 {
		return 0, 0, errorf(ErrProtocol, "GOAWAY last stream ID 0x%08x has the reserved bit set", last)
	}
	return last, ErrCode(binary.BigEndian.Uint32(p[4:])), nil
}

// truncate cuts s to at most MaxReasonLen bytes without splitting a UTF-8
// sequence, and replaces invalid UTF-8.
func truncate(s string) string {
	if !utf8.ValidString(s) {
		s = string([]rune(s)) // replaces invalid bytes with U+FFFD
	}
	if len(s) <= MaxReasonLen {
		return s
	}
	cut := MaxReasonLen
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}
