package abp

import (
	"context"
	"errors"
	"net"
	"sort"
	"sync"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Request is a task the peer asked this side to run.
type Request struct {
	StreamID uint32
	Skill    string
	Priority uint8
	Params   frame.Params
	// Body holds the request's DATA body, if it had one.
	Body       []byte
	DeadlineMS uint32
	// Conn is the connection the request arrived on; a handler can use it
	// to push to the client (Conn.Push).
	Conn *Conn
}

// Handler runs one task. It sends updates through w; the last one must have
// Final set. ctx is cancelled when the client sends CANCEL or RST_STREAM,
// or the connection ends.
//
// If the handler returns an error before its final update, the stream ends
// with a stream-level ERROR: the code from a *HandlerError, CANCELLED if ctx
// was cancelled, INTERNAL otherwise.
type Handler func(ctx context.Context, req *Request, w *UpdateWriter) error

// UpdateWriter sends a task's updates, or a push's.
type UpdateWriter struct {
	c     *Conn
	s     *stream
	ctx   context.Context
	final bool
}

// StreamID returns the stream the updates go to.
func (w *UpdateWriter) StreamID() uint32 { return w.s.id }

// Context is cancelled when the peer sends CANCEL or RST_STREAM on the
// stream, or the connection ends.
func (w *UpdateWriter) Context() context.Context { return w.ctx }

// Update sends one update: a TASK_UPDATE, plus a DATA body if u.Data is
// larger than frame.InlineMax, at the stream's priority. It waits for send
// credit if the peer's windows are full, and returns once the frames are
// written. The update with Final set ends the stream.
func (w *UpdateWriter) Update(ctx context.Context, u Update) error {
	if w.final {
		return errors.New("abp: update after the final update")
	}
	w.s.mu.Lock()
	err := w.s.err
	w.s.mu.Unlock()
	if err != nil {
		return err
	}
	head, body, err := w.c.encodeUpdate(u)
	if err != nil {
		return err
	}
	if !u.Final {
		return w.c.sendMessage(ctx, w.s, head, body, false)
	}
	// The stream stops counting against max_streams as soon as its final
	// message is queued, before the peer can see it and open another; it
	// leaves the table once the message is written.
	w.final = true
	w.c.endLocally(w.s)
	defer w.c.removeStream(w.s)
	return w.c.sendMessage(ctx, w.s, head, body, true)
}

// endLocally marks that this side has queued its END_STREAM on s.
func (c *Conn) endLocally(s *stream) {
	c.mu.Lock()
	s.localEnded = true
	c.cond.Broadcast()
	c.mu.Unlock()
}

type skillEntry struct {
	desc string
	h    Handler
}

// Server accepts ABP connections and runs tasks on them.
type Server struct {
	cfg Config

	mu       sync.Mutex
	handlers map[string]skillEntry
	conns    map[*Conn]struct{}
	lns      map[net.Listener]struct{}
	closed   bool
}

// NewServer returns a server with no skills.
func NewServer(cfg Config) *Server {
	return &Server{
		cfg:      cfg,
		handlers: make(map[string]skillEntry),
		conns:    make(map[*Conn]struct{}),
		lns:      make(map[net.Listener]struct{}),
	}
}

// HandleSkill registers a skill. It is announced in CAPABILITIES to
// connections that start afterwards.
func (srv *Server) HandleSkill(name, desc string, h Handler) {
	srv.mu.Lock()
	srv.handlers[name] = skillEntry{desc: desc, h: h}
	srv.mu.Unlock()
}

func (srv *Server) capabilities() frame.Capabilities {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	caps := frame.Capabilities{Skills: make([]frame.SkillInfo, 0, len(srv.handlers))}
	for name, e := range srv.handlers {
		caps.Skills = append(caps.Skills, frame.SkillInfo{Name: name, Desc: e.desc})
	}
	sort.Slice(caps.Skills, func(i, j int) bool { return caps.Skills[i].Name < caps.Skills[j].Name })
	return caps
}

// Serve accepts connections on ln until Close. For TLS, pass a listener
// from tls.NewListener.
func (srv *Server) Serve(ln net.Listener) error {
	srv.mu.Lock()
	if srv.closed {
		srv.mu.Unlock()
		return ErrClosed
	}
	srv.lns[ln] = struct{}{}
	srv.mu.Unlock()
	defer func() {
		srv.mu.Lock()
		delete(srv.lns, ln)
		srv.mu.Unlock()
	}()
	for {
		nc, err := ln.Accept()
		if err != nil {
			srv.mu.Lock()
			closed := srv.closed
			srv.mu.Unlock()
			if closed {
				return ErrClosed
			}
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}
			return err
		}
		if _, err := srv.ServeConn(nc); err != nil {
			nc.Close()
		}
	}
}

// ServeConn runs the server side of ABP over an existing connection, for
// example one end of net.Pipe in tests.
func (srv *Server) ServeConn(nc net.Conn) (*Conn, error) {
	c, err := newConn(nc, srv.cfg, false, srv)
	if err != nil {
		return nil, err
	}
	srv.mu.Lock()
	if srv.closed {
		srv.mu.Unlock()
		c.Close()
		return nil, ErrClosed
	}
	srv.conns[c] = struct{}{}
	srv.mu.Unlock()
	go func() {
		<-c.Done()
		srv.mu.Lock()
		delete(srv.conns, c)
		srv.mu.Unlock()
	}()
	return c, nil
}

// Close stops accepting and closes every connection.
func (srv *Server) Close() error {
	srv.mu.Lock()
	srv.closed = true
	lns := make([]net.Listener, 0, len(srv.lns))
	for ln := range srv.lns {
		lns = append(lns, ln)
	}
	conns := make([]*Conn, 0, len(srv.conns))
	for c := range srv.conns {
		conns = append(conns, c)
	}
	srv.mu.Unlock()
	for _, ln := range lns {
		ln.Close()
	}
	for _, c := range conns {
		c.Close()
	}
	return nil
}

// dispatch starts the handler for a complete request. Called by the reader.
func (srv *Server) dispatch(c *Conn, s *stream, body []byte) {
	req := s.req
	srv.mu.Lock()
	e, ok := srv.handlers[req.Skill]
	srv.mu.Unlock()
	if !ok {
		c.streamError(s, frame.ErrUnknownSkill, "unknown skill "+req.Skill)
		return
	}
	ctx, cancel := context.WithCancel(c.ctx)
	s.mu.Lock()
	s.cancel = cancel
	s.mu.Unlock()
	r := &Request{
		StreamID: s.id, Skill: req.Skill, Priority: req.Priority,
		Params: req.Params, Body: body, DeadlineMS: req.DeadlineMS, Conn: c,
	}
	go func() {
		defer cancel()
		w := &UpdateWriter{c: c, s: s, ctx: ctx}
		err := e.h(ctx, r, w)
		s.mu.Lock()
		streamErr := s.err
		s.mu.Unlock()
		switch {
		case w.final:
			c.removeStream(s)
		case streamErr != nil:
			// Reset by the peer or the connection ended: nothing to send.
			c.removeStream(s)
		default:
			code, msg := frame.ErrInternal, "handler returned without a final update"
			var he *HandlerError
			switch {
			case errors.As(err, &he):
				code, msg = he.Code, he.Msg
			case ctx.Err() != nil:
				code, msg = frame.ErrCancelled, "cancelled"
			case err != nil:
				msg = err.Error()
			}
			c.streamError(s, code, msg)
		}
	}()
}

// streamError ends a stream with a stream-level ERROR frame.
func (c *Conn) streamError(s *stream, code frame.ErrCode, msg string) {
	c.endStream(s, &StreamError{StreamID: s.id, Code: code, Msg: msg})
	c.sendControl(frame.TypeError, 0, s.id, frame.ErrorPayload(code, msg))
}
