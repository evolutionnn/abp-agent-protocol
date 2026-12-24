package agentb

import (
	"strings"
	"testing"
)

func TestLogFile(t *testing.T) {
	for _, size := range []int{1 << 20, 4 << 20, 5000, 100} {
		b := LogFile(size)
		if len(b) != size && size >= 1000 {
			t.Errorf("LogFile(%d) is %d bytes", size, len(b))
		}
		tail := LogTail(b, len(logTail))
		if !strings.Contains(tail[len(tail)-1], "duplicate message") || !strings.Contains(strings.Join(tail, "\n"), "head-of-line blocking") {
			t.Errorf("LogFile(%d): tail lost the incident: %q", size, tail)
		}
	}
}
