package abp

import "net"

// netConner is implemented by connections that wrap another one, like
// *tls.Conn and the benchmark's byte counter (internal/countconn).
type netConner interface{ NetConn() net.Conn }

// tcpConn returns the *net.TCPConn under nc, looking through wrappers that
// expose NetConn (TLS, byte counters), or nil.
func tcpConn(nc net.Conn) *net.TCPConn {
	for range 8 { // wrappers nest only a few levels deep
		switch c := nc.(type) {
		case *net.TCPConn:
			return c
		case netConner:
			nc = c.NetConn()
		default:
			return nil
		}
	}
	return nil
}
