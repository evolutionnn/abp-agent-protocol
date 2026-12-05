//go:build !windows

package harness

import "time"

const clockName = "monotonic"

var clockBase = time.Now()

// mono returns a monotonic time since process start.
func mono() time.Duration { return time.Since(clockBase) }
