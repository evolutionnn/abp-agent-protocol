package abp

import (
	"errors"
	"fmt"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// ErrClosed is returned for operations on a closed connection.
var ErrClosed = errors.New("abp: connection closed")

// StreamError ends one stream: a RST_STREAM or a stream-level ERROR, sent
// or received.
type StreamError struct {
	StreamID uint32
	Code     frame.ErrCode
	Msg      string
	// Remote is true when the peer ended the stream.
	Remote bool
}

func (e *StreamError) Error() string {
	who := "local"
	if e.Remote {
		who = "peer"
	}
	s := fmt.Sprintf("abp: stream %d reset by %s: %s", e.StreamID, who, e.Code)
	if e.Msg != "" {
		s += ": " + e.Msg
	}
	return s
}

// ConnError ends the whole connection: a connection-level ERROR, sent or
// received.
type ConnError struct {
	Code   frame.ErrCode
	Msg    string
	Remote bool
}

func (e *ConnError) Error() string {
	who := "local"
	if e.Remote {
		who = "peer"
	}
	return fmt.Sprintf("abp: connection error from %s: %s: %s", who, e.Code, e.Msg)
}

// HandlerError lets a handler choose the error code sent to the client.
// Any other error a handler returns is sent as INTERNAL.
type HandlerError struct {
	Code frame.ErrCode
	Msg  string
}

func (e *HandlerError) Error() string { return e.Code.String() + ": " + e.Msg }
