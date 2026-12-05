package abp

import (
	"fmt"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Receive-side flow control (IMPLEMENTATION_PLAN.md §3.5).
//
//   - Every TASK_UPDATE and DATA payload is charged to the connection window
//     on arrival, whatever its stream's state, and to the stream window if
//     the stream is open. Going below zero is FLOW_CONTROL.
//   - Credit comes back when the application consumes the data (Recv, or a
//     handler receiving its request body), or at once for frames on closed,
//     reset or refused streams, and for everything unread on a stream this
//     side ends. Without that, every cancellation would leak connection
//     credit until the connection stalls.
//   - WINDOW_UPDATE is batched: one is sent once consumed bytes pass half
//     the window, separately for each stream and for the connection.

// recvCredit is one receive window. Guarded by Conn.mu.
type recvCredit struct {
	avail    int64 // what the peer may still send
	consumed int64 // released bytes not yet returned with WINDOW_UPDATE
}

// charge records n bytes that arrived on s (nil for a closed or unknown
// stream).
func (c *Conn) charge(s *stream, n int) error {
	if n == 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if int64(n) > c.rc.avail {
		return &frame.Error{Code: frame.ErrFlowControl, Msg: fmt.Sprintf("%d bytes with %d left in the connection window", n, c.rc.avail)}
	}
	c.rc.avail -= int64(n)
	if s == nil {
		return nil
	}
	if int64(n) > s.rc.avail {
		return &frame.Error{Code: frame.ErrFlowControl, Msg: fmt.Sprintf("%d bytes with %d left in stream %d's window", n, s.rc.avail, s.id)}
	}
	s.rc.avail -= int64(n)
	s.held += int64(n)
	return nil
}

// consume returns the credit of n bytes of s that the application has now
// taken. It sends WINDOW_UPDATEs when a window is half used.
func (c *Conn) consume(s *stream, n int) {
	if n == 0 {
		return
	}
	c.mu.Lock()
	if s.creditDone {
		c.mu.Unlock()
		return // the stream ended and released its credit already
	}
	s.held -= int64(n)
	var streamInc, connInc int64
	// A stream that is no longer in the table will not receive more; only
	// the connection needs the credit back.
	if c.streams[s.id] == s {
		s.rc.consumed += int64(n)
		if s.rc.consumed >= int64(c.cfg.StreamWindow)/2 {
			streamInc = s.rc.consumed
			s.rc.avail += streamInc
			s.rc.consumed = 0
		}
	}
	connInc = c.releaseConnLocked(int64(n))
	c.mu.Unlock()
	if streamInc > 0 {
		c.sendControl(frame.TypeWindowUpdate, 0, s.id, frame.WindowUpdatePayload(uint32(streamInc)))
	}
	if connInc > 0 {
		c.sendControl(frame.TypeWindowUpdate, 0, 0, frame.WindowUpdatePayload(uint32(connInc)))
	}
}

// releaseConn returns connection credit for n bytes nobody will read.
func (c *Conn) releaseConn(n int64) {
	if n == 0 {
		return
	}
	c.mu.Lock()
	inc := c.releaseConnLocked(n)
	c.mu.Unlock()
	if inc > 0 {
		c.sendControl(frame.TypeWindowUpdate, 0, 0, frame.WindowUpdatePayload(uint32(inc)))
	}
}

func (c *Conn) releaseConnLocked(n int64) (inc int64) {
	c.rc.consumed += n
	if c.rc.consumed >= int64(c.cfg.ConnWindow)/2 {
		inc = c.rc.consumed
		c.rc.avail += inc
		c.rc.consumed = 0
	}
	return inc
}

// takeUnread marks s as done with credit and returns the bytes it was
// charged for but the application never consumed.
func (s *stream) takeUnread() int64 {
	c := s.c
	c.mu.Lock()
	defer c.mu.Unlock()
	if s.creditDone {
		return 0
	}
	s.creditDone = true
	n := s.held
	s.held = 0
	return n
}
