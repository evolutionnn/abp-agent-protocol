//go:build linux

package abp

import (
	"net"
	"syscall"
)

// tcpNotSentLowat is TCP_NOTSENT_LOWAT from linux/tcp.h. The syscall
// package does not define it.
const tcpNotSentLowat = 25

// setNotSentLowat limits the unsent bytes the kernel holds for this socket
// (§4.3). With it, sendmsg() stops adding buffers once the backlog reaches
// the limit, so the writer's next frame is chosen by the scheduler instead
// of waiting behind megabytes already committed. bytes < 0 leaves it off.
func setNotSentLowat(nc net.Conn, bytes int) {
	if bytes < 0 {
		return
	}
	tc := tcpConn(nc)
	if tc == nil {
		return
	}
	raw, err := tc.SyscallConn()
	if err != nil {
		return
	}
	raw.Control(func(fd uintptr) {
		syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpNotSentLowat, bytes)
	})
}
