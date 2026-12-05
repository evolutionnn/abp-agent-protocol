//go:build windows

package harness

import (
	"syscall"
	"time"
)

// processCPU returns the CPU time this process has used in user and kernel
// mode, from GetProcessTimes.
func processCPU() (user, sys time.Duration, ok bool) {
	h, err := syscall.GetCurrentProcess()
	if err != nil {
		return 0, 0, false
	}
	var creation, exit, kernel, usr syscall.Filetime
	if err := syscall.GetProcessTimes(h, &creation, &exit, &kernel, &usr); err != nil {
		return 0, 0, false
	}
	// Filetime counts 100 ns intervals; Nanoseconds() assumes an epoch, so
	// convert the raw value instead.
	ticks := func(f syscall.Filetime) time.Duration {
		return time.Duration((int64(f.HighDateTime)<<32 | int64(f.LowDateTime)) * 100)
	}
	return ticks(usr), ticks(kernel), true
}
