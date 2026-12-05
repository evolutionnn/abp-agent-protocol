package abp

import (
	"crypto/tls"
	"net"
)

// tcpConn returns the *net.TCPConn under nc, looking through TLS, or nil.
func tcpConn(nc net.Conn) *net.TCPConn {
	if tc, ok := nc.(*tls.Conn); ok {
		nc = tc.NetConn()
	}
	tcp, _ := nc.(*net.TCPConn)
	return tcp
}
