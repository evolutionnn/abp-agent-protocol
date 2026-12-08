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
// a slow stream; one writer asks the scheduler for the next frame; each
// server task and each received push runs in its own goroutine.
//
// Locks: mu guards the stream table, the handshake state and receive-side
// credit; wmu guards the scheduler and send-side credit. Lock order: mu
// before wmu. Nothing that holds wmu takes mu.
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
	rc         recvCredit // receive-side connection window (flow.go)

	sched // writer and scheduler state, guarded by wmu (sched.go)

	done chan struct{} // closed when both loops have exited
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
		rc:        recvCredit{avail: int64(cfg.ConnWindow)},
	}
	c.cond = sync.NewCond(&c.mu)
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.initSched()
	setNotSentLowat(nc, cfg.NotSentLowat)
	if isClient {
		c.nextID = 1
		// The client speaks first and may pipeline requests right after
		// its HELLO, without waiting for the server's (§3.3).
		c.sendControl(frame.TypeHello, 0, 0, hello.AppendTo(nil))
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

// Context is cancelled when the connection ends.
func (c *Conn) Context() context.Context { return c.ctx }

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
	if err := c.sendControl(frame.TypePing, 0, 0, data[:]); err != nil {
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

// peerMaxFrameLocked is the largest frame the peer accepts: the default
// until its HELLO arrives. Callers hold c.mu.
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

// shutdown ends the connection once. If errFrame is set (an ERROR we
// detected), it replaces everything still queued and is written before the
// socket closes.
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
	c.closeSched(err, errFrame)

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
		if err == nil && c.cfg.Trace != nil {
			c.trace(false, h, p, c.recvCodec())
		}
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
// with that code; stream-level problems are answered with RST_STREAM.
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
		c.sendControl(frame.TypePing, frame.FlagAck, 0, data[:])
		return nil
	case frame.TypeWindowUpdate:
		inc, err := frame.ParseWindowUpdate(p)
		if err != nil {
			return err
		}
		return c.onWindowUpdate(h.StreamID, inc)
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
	// HELLO only raises the defaults; add the difference to every send
	// window already in use (§3.3).
	c.applyPeerHelloLocked(hello)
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
	c.sendControl(frame.TypeHello, frame.FlagAck, 0, c.cfg.hello().AppendTo(nil))
	c.sendControl(frame.TypeCapabilities, 0, 0, caps)
	return nil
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
	defer c.mu.Unlock()
	select {
	case <-c.capsReady:
		return &frame.Error{Code: frame.ErrProtocol, Msg: "second CAPABILITIES"}
	default:
	}
	c.caps = caps.Skills
	close(c.capsReady)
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

// acceptPeerStream checks a new peer-opened stream ID: it must increase
// (else PROTOCOL for the connection) and fit under max_streams (else the
// stream is refused). Callers then register the stream.
func (c *Conn) acceptPeerStream(id uint32) (refused bool, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id <= c.lastPeerID {
		return false, &frame.Error{Code: frame.ErrProtocol, Msg: fmt.Sprintf("stream ID %d does not increase (last %d)", id, c.lastPeerID)}
	}
	c.lastPeerID = id
	active := 0
	for sid, s := range c.streams {
		if c.peerOpened(sid) && !s.localEnded {
			active++
		}
	}
	return uint32(active) >= c.cfg.MaxStreams, nil
}

func (c *Conn) onTaskRequest(h frame.Header, p []byte) error {
	if !c.peerOpened(h.StreamID) {
		return &frame.Error{Code: frame.ErrProtocol, Msg: fmt.Sprintf("TASK_REQUEST on stream %d, which this side opens", h.StreamID)}
	}
	refused, err := c.acceptPeerStream(h.StreamID)
	if err != nil {
		return err
	}
	// Server-initiated tasks (a TASK_REQUEST to the client) are not
	// supported; such streams are refused.
	if refused || c.srv == nil {
		c.rst(h.StreamID, frame.ErrRefusedStream)
		return nil
	}
	var req frame.TaskRequest
	if err := codec.Unmarshal(c.recvCodec(), p, &req); err != nil || req.Priority > frame.MaxPriority {
		c.rst(h.StreamID, frame.ErrProtocol)
		return nil
	}
	s := c.newStream(h.StreamID, req.Priority)
	s.req = &req
	c.register(s)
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
	if s == nil && c.peerOpened(h.StreamID) && c.isNewPeerStream(h.StreamID) {
		// A TASK_UPDATE that opens a stream is a push (§3.6).
		return c.openPush(h, p)
	}
	if s == nil || s.req != nil || s.sendOnly {
		// A closed stream, or one this side only sends on: drop the frame,
		// but still charge and release its credit (§3.5).
		if err := c.charge(nil, len(p)); err != nil {
			return err
		}
		c.releaseConn(int64(len(p)))
		return nil
	}
	if err := c.charge(s, len(p)); err != nil {
		return err
	}
	return c.onHead(s, h, p)
}

// onHead handles a TASK_UPDATE on a stream this side receives updates on.
func (c *Conn) onHead(s *stream, h frame.Header, p []byte) error {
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
		s.deliver(updateFromFrame(upd, nil), end, len(p))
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
	s.bodyCredit = len(p)
	return nil
}

// isNewPeerStream reports whether id is above every stream ID the peer has
// opened so far.
func (c *Conn) isNewPeerStream(id uint32) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return id > c.lastPeerID
}

func (c *Conn) onData(h frame.Header, p []byte) error {
	s := c.stream(h.StreamID)
	if s == nil {
		// Closed, reset or refused stream: charge and release (§3.5).
		if err := c.charge(nil, len(p)); err != nil {
			return err
		}
		c.releaseConn(int64(len(p)))
		return nil
	}
	if err := c.charge(s, len(p)); err != nil {
		return err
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
	// Body bytes are buffered until the message is complete, so their credit
	// comes back as they arrive: holding it until the application reads the
	// whole message would deadlock any body larger than the window.
	c.consume(s, len(p))
	if s.expect > 0 {
		if end {
			c.streamProtocolError(s, "END_STREAM before the body was complete")
		}
		return nil
	}
	body, credit := s.body, s.bodyCredit // credit: the head frame's bytes
	s.body, s.bodyCredit = nil, 0
	if s.req != nil {
		c.srv.dispatch(c, s, body)
		return nil
	}
	upd := s.upd
	s.upd = nil
	s.deliver(updateFromFrame(*upd, body), end, credit)
	if end {
		c.removeStream(s)
	}
	return nil
}

// rst sends RST_STREAM.
func (c *Conn) rst(id uint32, code frame.ErrCode) {
	c.sendControl(frame.TypeRstStream, 0, id, frame.RstStreamPayload(code))
}

// streamProtocolError resets a stream that broke the protocol.
func (c *Conn) streamProtocolError(s *stream, msg string) {
	c.rst(s.id, frame.ErrProtocol)
	c.endStream(s, &StreamError{StreamID: s.id, Code: frame.ErrProtocol, Msg: msg})
}

// endStream removes a stream, fails anything waiting on it, drops what it
// still had to send and releases the credit of what it received but nobody
// will read (§3.5).
func (c *Conn) endStream(s *stream, err error) {
	c.removeStream(s)
	s.fail(err)
	c.dropSends(s, err)
	c.releaseConn(s.takeUnread())
}

func (c *Conn) register(s *stream) {
	c.mu.Lock()
	c.streams[s.id] = s
	c.mu.Unlock()
}

func (c *Conn) removeStream(s *stream) {
	c.mu.Lock()
	if c.streams[s.id] == s {
		delete(c.streams, s.id)
		c.cond.Broadcast()
	}
	c.mu.Unlock()
}
