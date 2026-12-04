// Package httpconf holds the HTTP settings the baseline uses on both the
// server and the client, so that HTTP/2 and ABP run with the same frame
// size, windows and stream limit (IMPLEMENTATION_PLAN.md §2.5, §4.5).
//
// Record Settings() with every benchmark result.
package httpconf

import (
	"fmt"
	"net/http"
	"strings"
)

// Proto selects the HTTP version the baseline speaks.
type Proto string

const (
	// H1 is HTTP/1.1, over TLS or cleartext.
	H1 Proto = "h1"
	// H2 is HTTP/2 over TLS, negotiated with ALPN.
	H2 Proto = "h2"
	// H2C is HTTP/2 over cleartext, with prior knowledge. The TLS-off
	// configuration of the h2 baseline uses it.
	H2C Proto = "h2c"
)

// Parse converts a flag value to a Proto.
func Parse(s string) (Proto, error) {
	switch p := Proto(strings.ToLower(s)); p {
	case H1, H2, H2C:
		return p, nil
	}
	return "", fmt.Errorf("unknown protocol %q (want h1, h2 or h2c)", s)
}

// NeedsTLS reports whether the protocol runs over TLS.
func (p Proto) NeedsTLS() bool { return p == H2 }

// Protocols returns the http.Protocols value for p. Set it on both the
// server and the client Transport.
func (p Proto) Protocols() *http.Protocols {
	var ps http.Protocols
	switch p {
	case H1:
		ps.SetHTTP1(true)
	case H2:
		ps.SetHTTP2(true)
	case H2C:
		ps.SetUnencryptedHTTP2(true)
	}
	return &ps
}

// Values shared with ABP's defaults for the benchmarks. Changing one here
// means changing it in the ABP configuration too.
const (
	// MaxFrameSize matches ABP's max_frame_size. Without it, Go advertises
	// 1 MiB HTTP/2 frames, so a 1 MB response could travel as one frame
	// while ABP sends 64.
	MaxFrameSize = 16384
	// StreamWindow matches ABP's stream_window.
	StreamWindow = 1 << 20
	// ConnWindow matches ABP's conn_window. Go documents its receive
	// buffers as valid only below 4 MiB.
	ConnWindow = 3 << 20
	// MaxStreams matches ABP's max_streams. Go's server otherwise allows
	// 250, and Go's client then quietly opens extra TCP connections.
	MaxStreams = 1024
	// DefaultH1Pool is the main HTTP/1.1 baseline's connection pool (§2.3).
	DefaultH1Pool = 6
)

// ServerHTTP2 returns the HTTP/2 settings for http.Server.HTTP2.
func ServerHTTP2() *http.HTTP2Config {
	return &http.HTTP2Config{
		MaxConcurrentStreams:          MaxStreams,
		MaxReadFrameSize:              MaxFrameSize,
		MaxReceiveBufferPerStream:     StreamWindow,
		MaxReceiveBufferPerConnection: ConnWindow,
	}
}

// ClientHTTP2 returns the HTTP/2 settings for http.Transport.HTTP2. They
// matter for downloads: Go's client otherwise uses 4 MiB per stream and
// 1 GiB per connection.
func ClientHTTP2() *http.HTTP2Config {
	return &http.HTTP2Config{
		MaxReadFrameSize:              MaxFrameSize,
		MaxReceiveBufferPerStream:     StreamWindow,
		MaxReceiveBufferPerConnection: ConnWindow,
	}
}

// Settings returns the values to record with every result.
func Settings(p Proto, h1Pool int) map[string]any {
	m := map[string]any{
		"proto":          string(p),
		"max_frame_size": MaxFrameSize,
		"stream_window":  StreamWindow,
		"conn_window":    ConnWindow,
		"max_streams":    MaxStreams,
		"compression":    false,
	}
	if p == H1 {
		m["h1_pool"] = h1Pool
	}
	return m
}
