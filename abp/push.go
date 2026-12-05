package abp

import (
	"context"
	"sync"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Push streams (§3.6): a stream that opens with TASK_UPDATE is an
// unsolicited, one-way stream of updates from the side that opened it, for
// notifications nobody asked for. RelatedStream can tie it to a task, e.g.
// "the result of task 5 is ready". Pushes count against max_streams and use
// flow-control credit like any other TASK_UPDATE. Either side may push; the
// receiver handles them in Config.OnPush.

// Push opens a push stream with u as its first update and returns a writer
// for further updates. If u.Final is set, the push is a single message.
// It waits until the first update is written. The writer's Context ends
// when the receiver sends CANCEL or RST_STREAM.
func (c *Conn) Push(ctx context.Context, u Update, opts ...CallOption) (*UpdateWriter, error) {
	o := applyOpts(opts)
	head, body, err := c.encodeUpdate(u)
	if err != nil {
		return nil, err
	}
	wctx, cancel := context.WithCancel(c.ctx)
	s, done, err := c.openStream(ctx, o.priority, frame.TypeTaskUpdate, head, body, u.Final, int64(len(head)), func(s *stream) {
		s.sendOnly = true
		s.cancel = cancel
	})
	if err != nil {
		cancel()
		return nil, err
	}
	w := &UpdateWriter{c: c, s: s, ctx: wctx}
	if u.Final {
		w.final = true
		c.endLocally(s)
		defer c.removeStream(s)
		defer cancel()
	}
	if err := waitWritten(ctx, done); err != nil {
		c.rst(s.id, frame.ErrCancelled)
		c.endStream(s, err)
		return nil, err
	}
	return w, nil
}

// PushStream is a push the peer opened. Read its updates with Recv.
type PushStream struct {
	c    *Conn
	s    *stream
	once sync.Once
}

// StreamID returns the push's stream ID.
func (p *PushStream) StreamID() uint32 { return p.s.id }

// Recv returns the next update; io.EOF after the final one.
func (p *PushStream) Recv(ctx context.Context) (Update, error) { return p.s.recv(ctx) }

// Cancel asks the sender to stop (CANCEL). It may still send a final update.
func (p *PushStream) Cancel(reason string) error {
	return p.c.sendControl(frame.TypeCancel, 0, p.s.id, frame.CancelPayload(reason))
}

// Reset aborts the push with RST_STREAM(CANCELLED).
func (p *PushStream) Reset() {
	p.once.Do(func() {
		p.c.rst(p.s.id, frame.ErrCancelled)
		p.c.endStream(p.s, &StreamError{StreamID: p.s.id, Code: frame.ErrCancelled})
	})
}

// openPush handles a TASK_UPDATE that opens a stream. Called by the reader.
func (c *Conn) openPush(h frame.Header, p []byte) error {
	refused, err := c.acceptPeerStream(h.StreamID)
	if err != nil {
		return err
	}
	if refused || c.cfg.OnPush == nil {
		if err := c.charge(nil, len(p)); err != nil {
			return err
		}
		c.releaseConn(int64(len(p)))
		c.rst(h.StreamID, frame.ErrRefusedStream)
		return nil
	}
	s := c.newStream(h.StreamID, frame.DefaultPriority)
	ctx, cancel := context.WithCancel(c.ctx)
	s.cancel = cancel
	c.register(s)
	if err := c.charge(s, len(p)); err != nil {
		cancel()
		return err
	}
	if err := c.onHead(s, h, p); err != nil {
		cancel()
		return err
	}
	ps := &PushStream{c: c, s: s}
	go func() {
		defer cancel()
		c.cfg.OnPush(ctx, ps)
	}()
	return nil
}
