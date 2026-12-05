//go:build windows

package harness

import (
	"syscall"
	"time"
	"unsafe"
)

// On Windows, time.Now advances in steps of about 0.5 ms, too coarse for
// loopback latencies. QueryPerformanceCounter has sub-microsecond
// resolution.
var (
	kernel32 = syscall.NewLazyDLL("kernel32.dll")
	qpc      = kernel32.NewProc("QueryPerformanceCounter")
	qpcFreq  int64
	qpcBase  int64
)

const clockName = "QueryPerformanceCounter"

func init() {
	freq := kernel32.NewProc("QueryPerformanceFrequency")
	freq.Call(uintptr(unsafe.Pointer(&qpcFreq)))
	qpc.Call(uintptr(unsafe.Pointer(&qpcBase)))
	if qpcFreq <= 0 {
		qpcFreq = 1
	}
}

// mono returns a monotonic time since process start.
func mono() time.Duration {
	var c int64
	qpc.Call(uintptr(unsafe.Pointer(&c)))
	c -= qpcBase
	// Split to avoid overflowing c * 1e9.
	sec, rem := c/qpcFreq, c%qpcFreq
	return time.Duration(sec)*time.Second + time.Duration(rem*int64(time.Second)/qpcFreq)
}
