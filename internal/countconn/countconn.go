// Package countconn counts the bytes that cross raw TCP connections and the
// connections opened, for the benchmark's overhead and connection-count
// metrics (IMPLEMENTATION_PLAN.md §4.6).
//
// The wrapper sits directly on the TCP connection, beneath TLS when TLS is
// on, so it counts what the protocol puts on the wire at the application
// layer: framing, headers, payload encoding and TLS records. It does not
// count TCP/IP headers or retransmissions.
package countconn

import (
	"context"
	"net"
	"sync/atomic"
)

// Counter accumulates byte and connection counts. It is safe for
// concurrent use; one Counter is usually shared by every connection of one
// side of a benchmark run.
type Counter struct {
	in    atomic.Int64
	out   atomic.Int64
	conns atomic.Int64
}

// Snapshot is a point-in-time copy of a Counter.
type Snapshot struct {
	// BytesIn is the number of bytes read from the connections.
	BytesIn int64 `json:"bytes_in"`
	// BytesOut is the number of bytes written to the connections.
	BytesOut int64 `json:"bytes_out"`
	// Conns is the number of connections dialled or accepted.
	Conns int64 `json:"conns"`
}

// Snapshot returns the current counts.
func (c *Counter) Snapshot() Snapshot {
	return Snapshot{BytesIn: c.in.Load(), BytesOut: c.out.Load(), Conns: c.conns.Load()}
}

// Sub returns s - o, the counts accumulated between two snapshots.
func (s Snapshot) Sub(o Snapshot) Snapshot {
	return Snapshot{BytesIn: s.BytesIn - o.BytesIn, BytesOut: s.BytesOut - o.BytesOut, Conns: s.Conns - o.Conns}
}

// Wrap returns nc with its reads and writes counted in c. It does not count
// nc as a new connection; Dialer and Listener do that.
func Wrap(nc net.Conn, c *Counter) net.Conn { return &conn{Conn: nc, c: c} }

type conn struct {
	net.Conn
	c *Counter
}

func (cn *conn) Read(p []byte) (int, error) {
	n, err := cn.Conn.Read(p)
	cn.c.in.Add(int64(n))
	return n, err
}

func (cn *conn) Write(p []byte) (int, error) {
	n, err := cn.Conn.Write(p)
	cn.c.out.Add(int64(n))
	return n, err
}

// NetConn returns the wrapped connection, like tls.Conn.NetConn. ABP uses
// it to reach the TCP socket beneath the counter and set
// TCP_NOTSENT_LOWAT; without it the option was silently skipped in every
// benchmark run.
func (cn *conn) NetConn() net.Conn { return cn.Conn }

// DialFunc dials a connection, like net.Dialer.DialContext.
type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// Dialer returns a DialFunc that dials with base (a plain net.Dialer if
// nil), counts every successful dial in c and wraps the connection.
func Dialer(c *Counter, base DialFunc) DialFunc {
	if base == nil {
		var d net.Dialer
		base = d.DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		nc, err := base(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		c.conns.Add(1)
		return Wrap(nc, c), nil
	}
}

// Listener returns ln with every accepted connection counted in c and
// wrapped. Put TLS on top of it (tls.NewListener), not beneath.
func Listener(ln net.Listener, c *Counter) net.Listener { return &listener{Listener: ln, c: c} }

type listener struct {
	net.Listener
	c *Counter
}

func (l *listener) Accept() (net.Conn, error) {
	nc, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.c.conns.Add(1)
	return Wrap(nc, l.c), nil
}
