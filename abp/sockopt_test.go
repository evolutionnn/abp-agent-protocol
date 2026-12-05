package abp

import (
	"crypto/tls"
	"net"
	"testing"
)

type wrapped struct{ net.Conn }

func (w wrapped) NetConn() net.Conn { return w.Conn }

// TestTCPConnUnwraps: TCP_NOTSENT_LOWAT must reach the socket through TLS
// and through wrappers such as the benchmark's byte counter. A wrapper
// that hid the socket once made every benchmark run silently skip it.
func TestTCPConnUnwraps(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	raw, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	want := raw.(*net.TCPConn)
	for name, nc := range map[string]net.Conn{
		"raw":           raw,
		"wrapped":       wrapped{raw},
		"tls(wrapped)":  tls.Client(wrapped{raw}, &tls.Config{}),
		"wrapped(tls)":  wrapped{tls.Client(raw, &tls.Config{})},
		"wrapped twice": wrapped{wrapped{raw}},
	} {
		if got := tcpConn(nc); got != want {
			t.Errorf("%s: tcpConn = %v", name, got)
		}
	}
	if tcpConn(struct{ net.Conn }{raw}) != nil {
		t.Error("a wrapper without NetConn should not be seen through")
	}
}
