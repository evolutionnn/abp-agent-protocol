package agentb

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// LogFileName is the one file the file skill serves: a mobile client's
// connection log, for the language-model demo (agent A asks for it).
const LogFileName = "client-network.log"

// DefaultLogSize is the log's size when a request does not give one.
const DefaultLogSize = 1 << 20

// logTail is how the log ends: the incident agent A has to explain. A chat
// request stalls behind a photo upload on the same connection, on a lossy
// cell link.
var logTail = []string{
	"WARN  conn=3 link=LTE signal=-112dBm rtt=212ms loss=3.9% retrans=41",
	"INFO  conn=3 upload started: photos.zip 4.0MiB on the chat connection (one stream, no priority)",
	"WARN  conn=3 POST /api/chat queued behind upload segments for 1.4s",
	"WARN  conn=3 head-of-line blocking: chat response stalled 2.1s behind upload data",
	"ERROR conn=3 POST /api/chat timed out after 10s (retry 1/3)",
	"INFO  conn=3 rtt=380ms loss=6.8% retrans=97 cwnd=9",
	"WARN  conn=3 chat response stalled 2.3s while upload in flight",
	"INFO  conn=3 upload finished: 4.0MiB in 18.7s",
	"INFO  conn=3 chat latency back to 180ms after upload",
	"WARN  conn=3 user tapped send twice: duplicate message 7f3a",
}

// LogFile returns the connection log, exactly size bytes long (at least the
// tail): ordinary traffic lines, then the incident.
func LogFile(size int) []byte {
	start := time.Date(2026, 12, 8, 14, 0, 0, 0, time.UTC)
	var tail strings.Builder
	for i, l := range logTail {
		fmt.Fprintf(&tail, "%s %s\n", start.Add(time.Duration(3600+i*2)*time.Second).Format("2006-01-02T15:04:05.000Z"), l)
	}
	keep := max(size-tail.Len(), 0)
	var b strings.Builder
	b.Grow(keep + 128)
	for i := 0; b.Len() < keep; i++ {
		t := start.Add(time.Duration(i) * 50 * time.Millisecond)
		rtt := 42 + (i*7)%23
		fmt.Fprintf(&b, "%s INFO  conn=3 GET /api/feed?page=%d 200 rtt=%dms loss=0.%d%% cwnd=%d inflight=%dKiB\n",
			t.Format("2006-01-02T15:04:05.000Z"), i%40, rtt, i%3, 48+(i%16), 8+(i*3)%24)
	}
	out := []byte(b.String()[:keep])
	if keep > 0 {
		out[keep-1] = '\n' // the cut line still ends where the next begins
	}
	return append(out, tail.String()...)
}

// LogTail returns the last n lines of a log.
func LogTail(log []byte, n int) []string {
	lines := strings.Split(strings.TrimRight(string(log), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return lines
}

// serveFile is the file skill: it sends LogFileName, params.size bytes
// long, as one DATA body.
func serveFile(ctx context.Context, req *abp.Request, w *abp.UpdateWriter) error {
	if name := req.Params.Text; name != "" && name != LogFileName {
		return &abp.HandlerError{Code: frame.ErrInternal, Msg: fmt.Sprintf("no file %q; this agent has %s", name, LogFileName)}
	}
	size := int(req.Params.Size)
	if size <= 0 {
		size = DefaultLogSize
	}
	size = min(size, 16<<20)
	return w.Update(ctx, abp.Update{Seq: 1, Progress: 100, Data: LogFile(size), Final: true})
}
