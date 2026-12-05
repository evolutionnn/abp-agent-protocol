//go:build !linux

package abp

import "net"

// setNotSentLowat is Linux-only; elsewhere the kernel send buffer is left
// as it is. The benchmarks run on Linux (bench/netem).
func setNotSentLowat(net.Conn, int) {}
