// Package abp is ABP's connection runtime: one persistent connection per
// agent pair, many task streams multiplexed over it
// (IMPLEMENTATION_PLAN.md §3, §4.3).
//
// This is the M1 version: the handshake (with pipelining), task streams with
// head + body messages, CANCEL, RST_STREAM, PING and errors, sent by a FIFO
// writer. Flow control, the priority scheduler, push streams and
// server-initiated tasks come in M2. Until then, WINDOW_UPDATE frames are
// validated and ignored, and a task's priority is carried on the wire but
// does not change the send order.
package abp

import (
	"crypto/tls"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Config configures one side of a connection.
type Config struct {
	// AgentID identifies this side in HELLO.
	AgentID string
	// Codec is the encoding this side uses for every codec payload it
	// sends. Default: MessagePack.
	Codec frame.Codec
	// MaxFrameSize is the largest frame this side accepts. Default 16 384.
	MaxFrameSize uint32
	// StreamWindow and ConnWindow are the receive windows announced in
	// HELLO. Defaults: 65 536. (Enforced from M2.)
	StreamWindow uint32
	ConnWindow   uint32
	// MaxStreams is how many concurrent streams this side accepts from the
	// peer. Default 100; the benchmarks use 1024, like the HTTP/2 baseline.
	MaxStreams uint32
	// TLS, if set, wraps the connection in TLS: Dial uses it as the client
	// config. Servers wrap their listener with tls.NewListener instead.
	TLS *tls.Config
	// HandshakeTimeout bounds how long a server waits for the client's
	// HELLO. Default 10 s.
	HandshakeTimeout time.Duration
}

func (c Config) withDefaults() Config {
	if c.MaxFrameSize == 0 {
		c.MaxFrameSize = frame.DefaultMaxFrameSize
	}
	if c.StreamWindow == 0 {
		c.StreamWindow = frame.DefaultStreamWindow
	}
	if c.ConnWindow == 0 {
		c.ConnWindow = frame.DefaultConnWindow
	}
	if c.MaxStreams == 0 {
		c.MaxStreams = frame.DefaultMaxStreams
	}
	if c.HandshakeTimeout == 0 {
		c.HandshakeTimeout = 10 * time.Second
	}
	return c
}

func (c Config) hello() frame.Hello {
	return frame.Hello{
		Codec:        c.Codec,
		MaxFrameSize: c.MaxFrameSize,
		StreamWindow: c.StreamWindow,
		ConnWindow:   c.ConnWindow,
		MaxStreams:   c.MaxStreams,
		AgentID:      c.AgentID,
	}
}

// BenchConfig returns the settings the benchmarks use, matching the HTTP/2
// baseline (baseline/httpconf): 16 KiB frames, 1 MiB stream and 3 MiB
// connection windows, 1024 streams.
func BenchConfig(agentID string, codec frame.Codec) Config {
	return Config{
		AgentID:      agentID,
		Codec:        codec,
		MaxFrameSize: 16384,
		StreamWindow: 1 << 20,
		ConnWindow:   3 << 20,
		MaxStreams:   1024,
	}
}
