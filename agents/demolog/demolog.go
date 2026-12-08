// Package demolog writes the demo agents' log files:
//
//   - abp-trace.log: what ABP did. Both agents append to it, one line per
//     frame sent or received (abp.Config.Trace) plus the agents' own events,
//     each line tagged with the agent's name, so the two sides of the
//     connection read as one timeline.
//   - conversation.md: what the two language models said to each other
//     (agent-a -llm), readable as Markdown.
//
// Both files are appended to; every run starts with a header line.
package demolog

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
)

// File names inside the log directory.
const (
	TraceFile        = "abp-trace.log"
	ConversationFile = "conversation.md"
)

const stamp = "15:04:05.000000"

// Log is one append-only log file. Its methods are safe for concurrent use
// and do nothing on a nil *Log, so a disabled log needs no checks.
type Log struct {
	mu    sync.Mutex
	f     *os.File
	agent string
}

// Open opens (creating if needed) dir/name for appending, as agent. An empty
// dir disables logging: Open returns nil, nil.
func Open(dir, name, agent string) (*Log, error) {
	if dir == "" {
		return nil, nil
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, name), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Log{f: f, agent: agent}, nil
}

// Path returns the file's path, or "" for a nil Log.
func (l *Log) Path() string {
	if l == nil {
		return ""
	}
	return l.f.Name()
}

// Close closes the file.
func (l *Log) Close() error {
	if l == nil {
		return nil
	}
	return l.f.Close()
}

// write appends s in one write call: with O_APPEND, lines from the two
// agents never interleave mid-line.
func (l *Log) write(s string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.f.WriteString(s)
}

// Event appends one timestamped line for an agent-level event.
func (l *Log) Event(format string, args ...any) {
	if l == nil {
		return
	}
	l.write(fmt.Sprintf("%s %-8s %s\n", time.Now().Format(stamp), l.agent, fmt.Sprintf(format, args...)))
}

// Trace appends one line for a frame; pass it as abp.Config.Trace.
func (l *Log) Trace(e abp.TraceEvent) {
	if l == nil {
		return
	}
	l.write(fmt.Sprintf("%s %-8s %s\n", e.Time.Format(stamp), l.agent, e))
}

// Raw appends s as it is (for Markdown).
func (l *Log) Raw(s string) { l.write(s) }

// Start appends a header that separates this run from earlier ones.
func (l *Log) Start(what string) {
	if l == nil {
		return
	}
	l.write(fmt.Sprintf("\n%s ===== %s: %s =====\n", time.Now().Format("2006-01-02 15:04:05"), l.agent, what))
}
