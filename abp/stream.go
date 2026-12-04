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

// stream is one task stream.
type stream struct {
	id uint32
	c  *Conn

	// Assembly state, touched only by the reader goroutine.
	expect uint32             // body bytes still to come
	body   []byte             // body received so far
	req    *frame.TaskRequest // server: the request being assembled or served
	upd    *frame.TaskUpdate  // client: the head whose body is arriving

	mu     sync.Mutex
	cond   *sync.Cond
	inbox  []Update
	ended  bool  // the peer sent END_STREAM
	err    error // terminal error
	cancel context.CancelFunc
}

func newStream(c *Conn, id uint32) *stream {
	s := &stream{id: id, c: c}
	s.cond = sync.NewCond(&s.mu)
	return s
}

// deliver queues a complete update for Recv. It never blocks the reader.
func (s *stream) deliver(u Update, end bool) {
	s.mu.Lock()
	u.Final = end
	s.inbox = append(s.inbox, u)
	if end {
		s.ended = true
	}
	s.cond.Broadcast()
	s.mu.Unlock()
}

// fail ends the stream with err, unless it already ended.
func (s *stream) fail(err error) {
	s.mu.Lock()
	if s.err == nil && !s.ended {
		s.err = err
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
// that ended the stream.
func (s *stream) recv(ctx context.Context) (Update, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
		u := s.inbox[0]
		s.inbox[0] = Update{}
		s.inbox = s.inbox[1:]
		return u, nil
	case s.ended:
		return Update{}, io.EOF
	case s.err != nil:
		return Update{}, s.err
	}
	return Update{}, ctx.Err()
}

// sendMessage queues a head frame and its body, chunked to the peer's
// max_frame_size, with END_STREAM on the last frame if end is set. It waits
// until the last frame has been written, which keeps at most one message
// per stream in the send queue.
func (c *Conn) sendMessage(ctx context.Context, streamID uint32, typ frame.Type, head []byte, body []byte, end bool) error {
	frames, done := messageFrames(int(c.peerMaxFrame()), streamID, typ, head, body, end)
	if err := c.enqueue(frames...); err != nil {
		return err
	}
	return waitWritten(ctx, done)
}

func waitWritten(ctx context.Context, done chan error) error {
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// messageFrames builds the frames of one message. done receives the result
// of writing the last one.
func messageFrames(chunk int, streamID uint32, typ frame.Type, head []byte, body []byte, end bool) ([]outFrame, chan error) {
	frames := make([]outFrame, 0, 1+(len(body)+chunk-1)/chunk)
	headFlags := frame.Flags(0)
	if end && len(body) == 0 {
		headFlags = frame.FlagEndStream
	}
	frames = append(frames, outFrame{typ: typ, flags: headFlags, stream: streamID, payload: head})
	for off := 0; off < len(body); off += chunk {
		n := min(chunk, len(body)-off)
		f := outFrame{typ: frame.TypeData, stream: streamID, payload: body[off : off+n]}
		if end && off+n == len(body) {
			f.flags = frame.FlagEndStream
		}
		frames = append(frames, f)
	}
	done := make(chan error, 1)
	frames[len(frames)-1].done = done
	return frames, done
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
