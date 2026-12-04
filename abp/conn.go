package abp

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/codec"
	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Conn is one ABP connection. Both roles use it: the client gets it from
// Dial, the server creates one per accepted connection.
//
// Goroutines (§4.3): one reader runs the ReadFrame loop and never blocks on
// a slow stream; one writer drains the send queue; each server task runs its
// handler in its own goroutine.
type Conn struct {
	nc       net.Conn
	cfg      Config
	isClient bool
	srv      *Server // nil on the client
	send     codec.Codec

	ctx    context.Context // cancelled when the connection ends
	cancel context.CancelFunc

	mu         sync.Mutex
	cond       *sync.Cond // a stream ended, the peer's HELLO arrived, or the conn closed
	streams    map[uint32]*stream
	nextID     uint32 // next stream ID this side opens
	lastPeerID uint32 // highest stream ID the peer has opened
	peer       *frame.Hello
	recv       codec.Codec
	caps       []frame.SkillInfo
	capsReady  chan struct{}
	pings      map[[frame.PingLen]byte]chan struct{}
	pingSeq    uint64
	err        error

	// Lock order: mu before wmu. Nothing holding wmu takes mu.
	wmu     sync.Mutex
	wcond   *sync.Cond
	queue   []outFrame
	wclosed bool
	werr    error // why the queue closed

	done chan struct{} // closed when both loops have exited
}

// outFrame is a frame waiting for the writer. If done is not nil, the writer
// reports there when the frame has been written (or dropped).
type outFrame struct {
	typ     frame.Type
	flags   frame.Flags
	stream  uint32
	payload []byte
	done    chan error
}

func newConn(nc net.Conn, cfg Config, isClient bool, srv *Server) (*Conn, error) {
	cfg = cfg.withDefaults()
	hello := cfg.hello()
	if err := hello.Validate(); err != nil {
		return nil, fmt.Errorf("abp: invalid config: %w", err)
	}
	send, err := codec.For(cfg.Codec)
	if err != nil {
		return nil, err
	}
	c := &Conn{
		nc:        nc,
		cfg:       cfg,
		isClient:  isClient,
		srv:       srv,
		send:      send,
		streams:   make(map[uint32]*stream),
		capsReady: make(chan struct{}),
		pings:     make(map[[frame.PingLen]byte]chan struct{}),
		done:      make(chan struct{}),
	}
	c.cond = sync.NewCond(&c.mu)
	c.wcond = sync.NewCond(&c.wmu)
	c.ctx, c.cancel = context.WithCancel(context.Background())
	if isClient {
		c.nextID = 1
		// The client speaks first and may pipeline requests right after
		// its HELLO, without waiting for the server's (§3.3).
		c.enqueue(outFrame{typ: frame.TypeHello, payload: hello.AppendTo(nil)})
	} else {
		c.nextID = 2
		nc.SetReadDeadline(time.Now().Add(cfg.HandshakeTimeout))
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); c.readLoop() }()
	go func() { defer wg.Done(); c.writeLoop() }()
	go func() { wg.Wait(); close(c.done) }()
	return c, nil
}

// Close closes the connection. Calls in progress fail with ErrClosed.
func (c *Conn) Close() error {
	c.shutdown(ErrClosed, nil)
	<-c.done
	return nil
}

// Done is closed when the connection has ended and its goroutines have
// exited.
func (c *Conn) Done() <-chan struct{} { return c.done }

// Err returns why the connection ended, or nil while it is open.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

// PeerHello returns the peer's HELLO, waiting for it if needed.
func (c *Conn) PeerHello(ctx context.Context) (frame.Hello, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	stop := context.AfterFunc(ctx, c.broadcast)
	defer stop()
	for c.peer == nil && c.err == nil && ctx.Err() == nil {
		c.cond.Wait()
	}
	switch {
	case c.peer != nil:
		return *c.peer, nil
	case c.err != nil:
		return frame.Hello{}, c.err
	}
	return frame.Hello{}, ctx.Err()
}

// PeerCapabilities returns the skills the server announced, waiting for its
// CAPABILITIES frame if needed. Only clients receive CAPABILITIES.
func (c *Conn) PeerCapabilities(ctx context.Context) ([]frame.SkillInfo, error) {
	select {
	case <-c.capsReady:
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.caps, nil
	case <-c.ctx.Done():
		return nil, c.Err()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Ping sends a PING and returns the round-trip time.
func (c *Conn) Ping(ctx context.Context) (time.Duration, error) {
	var data [frame.PingLen]byte
	ch := make(chan struct{})
	c.mu.Lock()
	c.pingSeq++
	for i := range data {
		data[i] = byte(c.pingSeq >> (8 * i))
	}
	c.pings[data] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.pings, data)
		c.mu.Unlock()
	}()
	start := time.Now()
	if err := c.enqueue(outFrame{typ: frame.TypePing, payload: data[:]}); err != nil {
		return 0, err
	}
	select {
	case <-ch:
		return time.Since(start), nil
	case <-c.ctx.Done():
		return 0, c.Err()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (c *Conn) broadcast() {
	c.mu.Lock()
	c.cond.Broadcast()
	c.mu.Unlock()
}

// peerMaxFrame is the largest frame the peer accepts: the default until its
// HELLO arrives. Callers hold c.mu.
func (c *Conn) peerMaxFrameLocked() uint32 {
	if c.peer == nil {
		return frame.DefaultMaxFrameSize
	}
	return c.peer.MaxFrameSize
}

func (c *Conn) peerMaxFrame() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.peerMaxFrameLocked()
}

// ---------------------------------------------------------------- writer

// enqueue adds a frame to the FIFO send queue.
func (c *Conn) enqueue(fs ...outFrame) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.wclosed {
		return c.werr
	}
	c.queue = append(c.queue, fs...)
	c.wcond.Signal()
	return nil
}

// writeLoop writes queued frames in order. The bufio.Writer holds about one
// frame, so a 16 KiB frame goes to the kernel in one write, and small frames
// coalesce. It flushes whenever the queue runs empty (§4.3).
func (c *Conn) writeLoop() {
	defer c.nc.Close()
	bw := bufio.NewWriterSize(c.nc, frame.HeaderLen+int(frame.DefaultMaxFrameSize))
	var hdr [frame.HeaderLen]byte
	for {
		c.wmu.Lock()
		for len(c.queue) == 0 && !c.wclosed {
			c.wcond.Wait()
		}
		if len(c.queue) == 0 {
			c.wmu.Unlock()
			bw.Flush()
			return
		}
		f := c.queue[0]
		c.queue[0] = outFrame{}
		c.queue = c.queue[1:]
		if len(c.queue) == 0 {
			c.queue = nil
		}
		more := len(c.queue) > 0
		c.wmu.Unlock()

		h := frame.Header{Version: frame.Version, Type: f.typ, Flags: f.flags, StreamID: f.stream, Length: uint32(len(f.payload))}
		_, err := bw.Write(h.AppendTo(hdr[:0]))
		if err == nil {
			_, err = bw.Write(f.payload)
		}
		if err == nil && !more {
			err = bw.Flush()
		}
		if f.done != nil {
			f.done <- err
		}
		if err != nil {
			c.shutdown(err, nil)
			c.drainQueue()
			return
		}
	}
}

func (c *Conn) drainQueue() {
	c.wmu.Lock()
	q := c.queue
	c.queue = nil
	c.wmu.Unlock()
	for _, f := range q {
		if f.done != nil {
			f.done <- ErrClosed
		}
	}
}

// shutdown ends the connection once. If errFrame is set (an ERROR we detected),
// it replaces whatever was still queued and is written before the socket
// closes.
func (c *Conn) shutdown(err error, errFrame *outFrame) {
	c.mu.Lock()
	if c.err != nil {
		c.mu.Unlock()
		return
	}
	c.err = err
	streams := c.streams
	c.streams = make(map[uint32]*stream)
	c.cond.Broadcast()
	c.mu.Unlock()
	c.cancel()

	for _, s := range streams {
		s.fail(err)
	}

	c.wmu.Lock()
	dropped := c.queue
	c.queue = nil
	if errFrame != nil {
		c.queue = []outFrame{*errFrame}
	}
	c.wclosed = true
	c.werr = err
	c.wcond.Broadcast()
	c.wmu.Unlock()
	for _, f := range dropped {
		if f.done != nil {
			f.done <- ErrClosed
		}
	}
	// Bound the time spent writing the final ERROR to a dead peer. Without
	// one, close at once so the reader unblocks too.
	if errFrame != nil {
		c.nc.SetWriteDeadline(time.Now().Add(time.Second))
		time.AfterFunc(2*time.Second, func() { c.nc.Close() })
	} else {
		c.nc.Close()
	}
}

// connError ends the connection with an ERROR frame to the peer.
func (c *Conn) connError(fe *frame.Error) {
	ef := outFrame{typ: frame.TypeError, payload: frame.ErrorPayload(fe.Code, fe.Msg)}
	c.shutdown(&ConnError{Code: fe.Code, Msg: fe.Msg}, &ef)
}

// ---------------------------------------------------------------- reader

func (c *Conn) readLoop() {
	br := bufio.NewReaderSize(c.nc, 32<<10)
	for {
		h, p, err := frame.ReadFrame(br, c.cfg.MaxFrameSize)
		if err == nil {
			err = c.handle(h, p)
		}
		if err == nil {
			continue
		}
		var fe *frame.Error
		switch {
		case errors.As(err, &fe):
			c.connError(fe)
		case errors.Is(err, io.EOF), errors.Is(err, net.ErrClosed):
			c.shutdown(ErrClosed, nil)
		default:
			c.shutdown(err, nil)
		}
		return
	}
}

// handle processes one frame. A returned *frame.Error ends the connection
// with that code; stream-level problems are handled here with RST_STREAM.
func (c *Conn) handle(h frame.Header, p []byte) error {
	c.mu.Lock()
	gotHello := c.peer != nil
	c.mu.Unlock()
	if !gotHello && h.Type != frame.TypeHello && !(h.Type == frame.TypeError && h.StreamID == 0) {
		return &frame.Error{Code: frame.ErrProtocol, Msg: fmt.Sprintf("first frame is %s, want HELLO", h.Type)}
	}
	if err := h.CheckStream(); err != nil {
		return err
	}
	switch h.Type {
	case frame.TypeHello:
		return c.onHello(h, p)
	case frame.TypeCapabilities:
		return c.onCapabilities(p)
	case frame.TypePing:
		data, err := frame.ParsePing(p)
		if err != nil {
			return err
		}
		if h.Flags.Has(frame.FlagAck) {
			c.mu.Lock()
			if ch, ok := c.pings[data]; ok {
				close(ch)
				delete(c.pings, data)
			}
			c.mu.Unlock()
			return nil
		}
		return c.ignoreClosed(c.enqueue(outFrame{typ: frame.TypePing, flags: frame.FlagAck, payload: data[:]}))
	case frame.TypeWindowUpdate:
		_, err := frame.ParseWindowUpdate(p) // flow control arrives in M2
		return err
	case frame.TypeError:
		code, msg, err := frame.ParseError(p)
		if err != nil {
			return err
		}
		if h.StreamID == 0 {
			c.shutdown(&ConnError{Code: code, Msg: msg, Remote: true}, nil)
			return nil
		}
		if s := c.stream(h.StreamID); s != nil {
			c.endStream(s, &StreamError{StreamID: s.id, Code: code, Msg: msg, Remote: true})
		}
		return nil
	case frame.TypeGoAway:
		_, code, err := frame.ParseGoAway(p)
		if err != nil {
			return err
		}
		c.shutdown(&ConnError{Code: code, Msg: "GOAWAY", Remote: true}, nil)
		return nil
	case frame.TypeTaskRequest:
		return c.onTaskRequest(h, p)
	case frame.TypeTaskUpdate:
		return c.onTaskUpdate(h, p)
	case frame.TypeData:
		return c.onData(h, p)
	case frame.TypeCancel:
		if _, err := frame.ParseCancel(p); err != nil {
			return err
		}
		if s := c.stream(h.StreamID); s != nil {
			s.cancelHandler()
		}
		return nil
	case frame.TypeRstStream:
		code, err := frame.ParseRstStream(p)
		if err != nil {
			return err
		}
		if s := c.stream(h.StreamID); s != nil {
			c.endStream(s, &StreamError{StreamID: s.id, Code: code, Remote: true})
		}
		return nil
	}
	return nil // unknown frame types are ignored
}

// ignoreClosed drops the error of a send that failed only because the
// connection is going away; the reader will notice on its own.
func (c *Conn) ignoreClosed(err error) error {
	if err != nil && c.ctx.Err() != nil {
		return nil
	}
	return err
}

func (c *Conn) onHello(h frame.Header, p []byte) error {
	hello, err := frame.ParseHello(p)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.peer != nil {
		c.mu.Unlock()
		return &frame.Error{Code: frame.ErrProtocol, Msg: "second HELLO"}
	}
	if c.isClient != h.Flags.Has(frame.FlagAck) {
		c.mu.Unlock()
		return &frame.Error{Code: frame.ErrProtocol, Msg: "only the server's HELLO carries ACK"}
	}
	recv, err := codec.For(hello.Codec)
	if err != nil {
		c.mu.Unlock()
		return err
	}
	c.peer = &hello
	c.recv = recv
	c.cond.Broadcast()
	c.mu.Unlock()

	if c.isClient {
		return nil
	}
	c.nc.SetReadDeadline(time.Time{})
	caps, err := c.send.Marshal(c.srv.capabilities())
	if err != nil {
		return err
	}
	return c.ignoreClosed(c.enqueue(
		outFrame{typ: frame.TypeHello, flags: frame.FlagAck, payload: c.cfg.hello().AppendTo(nil)},
		outFrame{typ: frame.TypeCapabilities, payload: caps},
	))
}

func (c *Conn) onCapabilities(p []byte) error {
	if !c.isClient {
		return &frame.Error{Code: frame.ErrProtocol, Msg: "CAPABILITIES from the client"}
	}
	var caps frame.Capabilities
	if err := codec.Unmarshal(c.recvCodec(), p, &caps); err != nil {
		return err
	}
	c.mu.Lock()
	select {
	case <-c.capsReady:
		c.mu.Unlock()
		return &frame.Error{Code: frame.ErrProtocol, Msg: "second CAPABILITIES"}
	default:
	}
	c.caps = caps.Skills
	close(c.capsReady)
	c.mu.Unlock()
	return nil
}

func (c *Conn) recvCodec() codec.Codec {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.recv
}

func (c *Conn) stream(id uint32) *stream {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.streams[id]
}

// peerOpened reports whether a stream ID belongs to the peer.
func (c *Conn) peerOpened(id uint32) bool { return frame.ClientInitiated(id) != c.isClient }

func (c *Conn) onTaskRequest(h frame.Header, p []byte) error {
	if !c.peerOpened(h.StreamID) {
		return &frame.Error{Code: frame.ErrProtocol, Msg: fmt.Sprintf("TASK_REQUEST on stream %d, which this side opens", h.StreamID)}
	}
	c.mu.Lock()
	if h.StreamID <= c.lastPeerID {
		c.mu.Unlock()
		return &frame.Error{Code: frame.ErrProtocol, Msg: fmt.Sprintf("stream ID %d does not increase (last %d)", h.StreamID, c.lastPeerID)}
	}
	c.lastPeerID = h.StreamID
	active := 0
	for id := range c.streams {
		if c.peerOpened(id) {
			active++
		}
	}
	c.mu.Unlock()

	if c.srv == nil {
		// Server-initiated tasks arrive in M2.
		return c.ignoreClosed(c.rst(h.StreamID, frame.ErrRefusedStream))
	}
	if uint32(active) >= c.cfg.MaxStreams {
		return c.ignoreClosed(c.rst(h.StreamID, frame.ErrRefusedStream))
	}
	var req frame.TaskRequest
	if err := codec.Unmarshal(c.recvCodec(), p, &req); err != nil {
		return c.ignoreClosed(c.rst(h.StreamID, frame.ErrProtocol))
	}
	if req.Priority > frame.MaxPriority {
		return c.ignoreClosed(c.rst(h.StreamID, frame.ErrProtocol))
	}
	s := newStream(c, h.StreamID)
	s.req = &req
	c.mu.Lock()
	c.streams[s.id] = s
	c.mu.Unlock()
	if req.BodyLen == 0 {
		c.srv.dispatch(c, s, nil)
		return nil
	}
	if h.Flags.Has(frame.FlagEndStream) {
		c.streamProtocolError(s, "END_STREAM on a head frame that announces a body")
		return nil
	}
	s.expect = req.BodyLen
	return nil
}

func (c *Conn) onTaskUpdate(h frame.Header, p []byte) error {
	s := c.stream(h.StreamID)
	if s == nil || !c.isClient || c.peerOpened(h.StreamID) {
		// A TASK_UPDATE that opens a stream is a push (§3.6), which
		// arrives in M2. Updates on closed streams are dropped.
		if c.peerOpened(h.StreamID) && c.newPeerStream(h.StreamID) {
			return c.ignoreClosed(c.rst(h.StreamID, frame.ErrRefusedStream))
		}
		return nil
	}
	if s.expect > 0 {
		c.streamProtocolError(s, "TASK_UPDATE before the previous body was complete")
		return nil
	}
	var upd frame.TaskUpdate
	if err := codec.Unmarshal(c.recvCodec(), p, &upd); err != nil {
		c.streamProtocolError(s, err.Error())
		return nil
	}
	end := h.Flags.Has(frame.FlagEndStream)
	if upd.BodyLen == 0 {
		s.deliver(updateFromFrame(upd, nil), end)
		if end {
			c.removeStream(s)
		}
		return nil
	}
	if end {
		c.streamProtocolError(s, "END_STREAM on a head frame that announces a body")
		return nil
	}
	s.upd = &upd
	s.expect = upd.BodyLen
	return nil
}

// newPeerStream records a peer stream ID that opens a new stream, and
// reports whether it is new.
func (c *Conn) newPeerStream(id uint32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id <= c.lastPeerID {
		return false
	}
	c.lastPeerID = id
	return true
}

func (c *Conn) onData(h frame.Header, p []byte) error {
	s := c.stream(h.StreamID)
	if s == nil {
		return nil // closed or reset stream: drop (credit release arrives in M2)
	}
	if s.expect == 0 {
		c.streamProtocolError(s, "DATA without an announced body")
		return nil
	}
	if uint32(len(p)) > s.expect {
		c.streamProtocolError(s, fmt.Sprintf("DATA of %d bytes, only %d announced", len(p), s.expect))
		return nil
	}
	end := h.Flags.Has(frame.FlagEndStream)
	s.expect -= uint32(len(p))
	s.body = append(s.body, p...)
	if s.expect > 0 {
		if end {
			c.streamProtocolError(s, "END_STREAM before the body was complete")
		}
		return nil
	}
	body := s.body
	s.body = nil
	if s.req != nil && s.upd == nil && !c.isClient {
		c.srv.dispatch(c, s, body)
		return nil
	}
	upd := s.upd
	s.upd = nil
	s.deliver(updateFromFrame(*upd, body), end)
	if end {
		c.removeStream(s)
	}
	return nil
}

// rst sends RST_STREAM.
func (c *Conn) rst(id uint32, code frame.ErrCode) error {
	return c.enqueue(outFrame{typ: frame.TypeRstStream, stream: id, payload: frame.RstStreamPayload(code)})
}

// streamProtocolError resets a stream that broke the protocol.
func (c *Conn) streamProtocolError(s *stream, msg string) {
	c.rst(s.id, frame.ErrProtocol)
	c.endStream(s, &StreamError{StreamID: s.id, Code: frame.ErrProtocol, Msg: msg})
}

// endStream removes a stream and fails anything waiting on it.
func (c *Conn) endStream(s *stream, err error) {
	c.removeStream(s)
	s.fail(err)
}

func (c *Conn) removeStream(s *stream) {
	c.mu.Lock()
	if c.streams[s.id] == s {
		delete(c.streams, s.id)
		c.cond.Broadcast()
	}
	c.mu.Unlock()
}
