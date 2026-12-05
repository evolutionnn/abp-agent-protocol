package abp

import (
	"context"
	"io"
	"sync"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Update is one partial or final result of a task, as the application sees
// it. The runtime decides whether Data travels inline in the TASK_UPDATE or
// as a DATA body (§3.4).
type Update struct {
	Seq      uint32
	Progress uint8
	Data     []byte
	// Binary marks Data as binary rather than text. Data that arrived as a
	// DATA body is always reported as binary.
	Binary bool
	// RelatedStream ties the update to another stream (used by pushes).
	RelatedStream uint32
	Final         bool
}

func updateFromFrame(u frame.TaskUpdate, body []byte) Update {
	out := Update{Seq: u.Seq, Progress: u.Progress, RelatedStream: u.RelatedStream}
	switch {
	case body != nil:
		out.Data, out.Binary = body, true
	case len(u.Bin) > 0:
		out.Data, out.Binary = u.Bin, true
	default:
		out.Data = []byte(u.Text)
	}
	return out
}

// stream is one task or push stream.
type stream struct {
	id uint32
	c  *Conn

	// Assembly state, touched only by the reader goroutine.
	expect     uint32             // body bytes still to come
	body       []byte             // body received so far
	bodyCredit int                // bytes charged for the message being assembled
	req        *frame.TaskRequest // server side: the task this side runs
	upd        *frame.TaskUpdate  // the head whose body is arriving

	sendOnly bool // a push this side opened: it only sends
	// localEnded: this side queued its END_STREAM. The stream no longer
	// counts against max_streams, but stays in the table until the frames
	// are written, so WINDOW_UPDATEs for it still arrive. Guarded by Conn.mu.
	localEnded bool

	send sendState // guarded by Conn.wmu (sched.go)

	// Receive credit, guarded by Conn.mu (flow.go).
	rc         recvCredit
	held       int64 // charged but not yet consumed
	creditDone bool

	mu     sync.Mutex
	cond   *sync.Cond
	inbox  []inboxItem
	ended  bool  // the peer sent END_STREAM
	err    error // terminal error
	cancel context.CancelFunc
}

type inboxItem struct {
	u      Update
	credit int
}

// newStreamLocked creates a stream whose send window starts at the peer's
// stream_window (the default until its HELLO arrives). Callers hold c.mu.
func (c *Conn) newStreamLocked(id uint32, priority uint8) *stream {
	s := &stream{id: id, c: c}
	s.cond = sync.NewCond(&s.mu)
	s.rc.avail = int64(c.cfg.StreamWindow)
	s.send.window = int64(frame.DefaultStreamWindow)
	if c.peer != nil {
		s.send.window = int64(c.peer.StreamWindow)
	}
	s.send.level = int(min(priority, frame.MaxPriority))
	if c.cfg.DisablePriority {
		s.send.level = 0
	}
	return s
}

func (c *Conn) newStream(id uint32, priority uint8) *stream {
	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.newStreamLocked(id, priority)
	// Peer-opened streams can send at once: their opener is the peer's.
	s.send.opened = true
	return s
}

// deliver queues a complete update for Recv. It never blocks the reader.
func (s *stream) deliver(u Update, end bool, credit int) {
	s.mu.Lock()
	u.Final = end
	s.inbox = append(s.inbox, inboxItem{u: u, credit: credit})
	if end {
		s.ended = true
	}
	s.cond.Broadcast()
	s.mu.Unlock()
}

// fail ends the stream with err, unless it already ended cleanly. Updates
// not yet read are discarded; endStream releases their credit.
func (s *stream) fail(err error) {
	s.mu.Lock()
	if s.err == nil && !s.ended {
		s.err = err
		s.inbox = nil
	}
	cancel := s.cancel
	s.cond.Broadcast()
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *stream) cancelHandler() {
	s.mu.Lock()
	cancel := s.cancel
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// recv returns the next update, io.EOF after the final one, or the error
// that ended the stream. Taking an update returns its flow-control credit.
func (s *stream) recv(ctx context.Context) (Update, error) {
	s.mu.Lock()
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		s.cond.Broadcast()
		s.mu.Unlock()
	})
	defer stop()
	for len(s.inbox) == 0 && !s.ended && s.err == nil && ctx.Err() == nil {
		s.cond.Wait()
	}
	switch {
	case len(s.inbox) > 0:
		it := s.inbox[0]
		s.inbox[0] = inboxItem{}
		s.inbox = s.inbox[1:]
		s.mu.Unlock()
		s.c.consume(s, it.credit)
		return it.u, nil
	case s.ended:
		s.mu.Unlock()
		return Update{}, io.EOF
	case s.err != nil:
		err := s.err
		s.mu.Unlock()
		return Update{}, err
	}
	s.mu.Unlock()
	return Update{}, ctx.Err()
}

// encodeUpdate builds a TASK_UPDATE head for u. Data up to InlineMax goes
// inline; larger data is returned as the body.
func (c *Conn) encodeUpdate(u Update) (head, body []byte, err error) {
	fu := frame.TaskUpdate{Seq: u.Seq, Progress: u.Progress, RelatedStream: u.RelatedStream}
	switch {
	case len(u.Data) > frame.InlineMax:
		body = u.Data
		fu.BodyLen = uint32(len(body))
	case u.Binary:
		fu.Bin = u.Data
	default:
		fu.Text = string(u.Data)
	}
	head, err = codecHead(c, fu)
	return head, body, err
}
