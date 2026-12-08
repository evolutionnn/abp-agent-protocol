// Package abp is ABP's connection runtime: one persistent connection per
// agent pair, many task streams multiplexed over it
// (IMPLEMENTATION_PLAN.md §3, §4.3).
//
// It implements the handshake (with pipelining), task streams with head +
// body messages, push streams, CANCEL, RST_STREAM, PING and errors;
// per-stream and per-connection flow control; and a priority write
// scheduler (sched.go). Server-initiated tasks (a TASK_REQUEST from the
// server) are not supported and are refused.
package abp

import (
	"context"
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
	// HELLO. Defaults: 65 536.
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

	// DisablePriority puts every stream on one level, so the scheduler only
	// shares bytes fairly (experiment 5's "priority off").
	DisablePriority bool
	// NotSentLowat sets TCP_NOTSENT_LOWAT on Linux: the kernel keeps at
	// most about this many unsent bytes, so frames already handed to it
	// cannot pile up ahead of an urgent one (§4.3). 0 means the default,
	// 32 KiB; a negative value leaves the option off (experiment 5's
	// "lowat off"). Ignored on other systems.
	NotSentLowat int

	// OnPush receives push streams the peer opens (§3.6). It runs in its
	// own goroutine; ctx ends with the connection. If nil, pushes are
	// refused with RST_STREAM(REFUSED_STREAM).
	OnPush func(ctx context.Context, p *PushStream)

	// Trace, if set, is called for every frame the connection sends or
	// receives, from the connection's reader and writer goroutines, so it
	// must be safe for concurrent use and quick. For demos and debugging:
	// it decodes every payload, so leave it nil in benchmarks.
	Trace func(TraceEvent)
}

// DefaultNotSentLowat is the TCP_NOTSENT_LOWAT used when Config leaves it 0.
const DefaultNotSentLowat = 32 << 10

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
	if c.NotSentLowat == 0 {
		c.NotSentLowat = DefaultNotSentLowat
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
