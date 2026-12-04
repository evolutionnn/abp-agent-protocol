package abp

import (
	"context"
	"crypto/tls"
	"net"
	"sync"

	"github.com/evolutionnn/abp-agent-protocol/codec"
	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Dial opens a client connection to addr. TCP_NODELAY is on (Go's default).
// It returns once TCP (and TLS) are up and the client's HELLO is queued: it
// does not wait for the server's HELLO, so the first Call costs no extra
// round trip (§3.3).
func Dial(ctx context.Context, addr string, cfg Config) (*Conn, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if cfg.TLS != nil {
		tcfg := cfg.TLS
		if tcfg.ServerName == "" && !tcfg.InsecureSkipVerify {
			// Like tls.Dial: verify the certificate against the host dialled.
			host, _, _ := net.SplitHostPort(addr)
			tcfg = tcfg.Clone()
			tcfg.ServerName = host
		}
		tc := tls.Client(nc, tcfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			nc.Close()
			return nil, err
		}
		nc = tc
	}
	c, err := NewClientConn(nc, cfg)
	if err != nil {
		nc.Close()
	}
	return c, err
}

// NewClientConn runs the client side of ABP over an existing connection,
// for example one end of net.Pipe in tests.
func NewClientConn(nc net.Conn, cfg Config) (*Conn, error) {
	return newConn(nc, cfg, true, nil)
}

// CallOption configures a Call.
type CallOption func(*callOpts)

type callOpts struct {
	priority   uint8
	deadlineMS uint32
}

// WithPriority sets the task's priority, 0 (most urgent) to 7. Default:
// frame.DefaultPriority (5). The FIFO writer of M1 sends it but does not
// act on it yet.
func WithPriority(p uint8) CallOption {
	return func(o *callOpts) { o.priority = min(p, frame.MaxPriority) }
}

// WithDeadlineMS sends the task's deadline in milliseconds.
func WithDeadlineMS(ms uint32) CallOption { return func(o *callOpts) { o.deadlineMS = ms } }

// Call is a task this side opened. Read its updates with Recv.
type Call struct {
	c    *Conn
	s    *stream
	stop func() bool
	once sync.Once
}

// StreamID returns the call's stream ID.
func (cl *Call) StreamID() uint32 { return cl.s.id }

// Call opens a task stream and sends a TASK_REQUEST for skill. If body is
// not empty it follows as DATA (use it for payloads above
// frame.InlineMax). Call waits while this side already has as many open
// streams as the peer accepts (100 until the peer's HELLO says otherwise).
//
// Cancelling ctx resets the stream with RST_STREAM(CANCELLED); the server's
// handler sees its context cancelled.
func (c *Conn) Call(ctx context.Context, skill string, params frame.Params, body []byte, opts ...CallOption) (*Call, error) {
	o := callOpts{priority: frame.DefaultPriority}
	for _, opt := range opts {
		opt(&o)
	}

	req := frame.TaskRequest{Skill: skill, Priority: o.priority, Params: params, BodyLen: uint32(len(body)), DeadlineMS: o.deadlineMS}
	head, err := codecHead(c, req)
	if err != nil {
		return nil, err
	}

	// Allocating the stream ID and queueing its first frame happen under
	// one lock: stream IDs must reach the peer in increasing order (§3.1).
	c.mu.Lock()
	stopWait := context.AfterFunc(ctx, c.broadcast)
	for c.err == nil && ctx.Err() == nil && c.ownStreamsLocked() >= c.peerMaxStreamsLocked() {
		c.cond.Wait()
	}
	stopWait()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	s := newStream(c, c.nextID)
	c.nextID += 2
	frames, done := messageFrames(int(c.peerMaxFrameLocked()), s.id, frame.TypeTaskRequest, head, body, true)
	if err := c.enqueue(frames...); err != nil {
		c.mu.Unlock()
		return nil, err
	}
	c.streams[s.id] = s
	c.mu.Unlock()

	cl := &Call{c: c, s: s}
	cl.stop = context.AfterFunc(ctx, func() { cl.reset(frame.ErrCancelled, ctx.Err()) })
	if err := waitWritten(ctx, done); err != nil {
		cl.reset(frame.ErrCancelled, err)
		return nil, err
	}
	return cl, nil
}

// Recv returns the next update. After the final update it returns io.EOF.
// If the stream was reset or failed it returns a *StreamError, a
// *ConnError, ErrClosed or the cancelled context's error.
func (cl *Call) Recv() (Update, error) {
	u, err := cl.s.recv(context.Background())
	if err != nil || u.Final {
		cl.stop()
	}
	return u, err
}

// Cancel sends CANCEL: an application-level "please stop". The server's
// handler sees its context cancelled and may still send a final update
// (§2.6). Keep calling Recv until it returns an error.
func (cl *Call) Cancel(reason string) error {
	return cl.c.enqueue(outFrame{typ: frame.TypeCancel, stream: cl.s.id, payload: frame.CancelPayload(reason)})
}

// Reset aborts the call with RST_STREAM(CANCELLED). Nothing more arrives on
// the stream.
func (cl *Call) Reset() { cl.reset(frame.ErrCancelled, nil) }

func (cl *Call) reset(code frame.ErrCode, cause error) {
	cl.once.Do(func() {
		cl.c.rst(cl.s.id, code)
		err := cause
		if err == nil {
			err = &StreamError{StreamID: cl.s.id, Code: code}
		}
		cl.c.endStream(cl.s, err)
	})
}

func (c *Conn) ownStreamsLocked() uint32 {
	var n uint32
	for id := range c.streams {
		if !c.peerOpened(id) {
			n++
		}
	}
	return n
}

func (c *Conn) peerMaxStreamsLocked() uint32 {
	if c.peer == nil {
		return frame.DefaultMaxStreams
	}
	return c.peer.MaxStreams
}

func codecHead(c *Conn, v any) ([]byte, error) {
	return codec.MarshalHead(c.send, v, c.peerMaxFrame())
}
