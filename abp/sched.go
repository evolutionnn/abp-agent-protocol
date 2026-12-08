package abp

import (
	"bufio"
	"context"
	"sync"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// The write scheduler (IMPLEMENTATION_PLAN.md §4.3). The writer goroutine
// asks it for one frame at a time and writes it, so every decision is made
// as late as possible. Order:
//
//  1. Control frames (HELLO, CAPABILITIES, PING, WINDOW_UPDATE, CANCEL,
//     RST_STREAM, ERROR), FIFO.
//  2. Stream-opening frames (TASK_REQUEST, or the TASK_UPDATE that opens a
//     push), FIFO, because a side's stream IDs must reach the peer in
//     increasing order. A push opener also waits for credit.
//  3. Stream frames by priority level, 0 (most urgent) to 7, strictly: a
//     lower level sends only when no higher level has an eligible frame.
//  4. Within a level, byte-based deficit round-robin: each stream gets a
//     16 KiB quantum per round and may overdraw by one frame.
//  5. Starvation protection: a lower level that had eligible data while
//     1 MiB of higher-level traffic went out gets one quantum.
//
// A stream is eligible only if both send windows cover its next frame: a
// whole TASK_UPDATE (it cannot be split), or 1 byte of DATA. Bodies are cut
// into DATA frames only when it is their turn (lazy chunking).

const (
	numLevels       = int(frame.MaxPriority) + 1
	quantum         = 16384
	starvationBytes = 1 << 20
)

// outFrame is a complete frame for the control or open queue. If done is
// not nil, the writer reports there once the frame is written or dropped.
type outFrame struct {
	typ     frame.Type
	flags   frame.Flags
	stream  uint32
	payload []byte
	done    chan error
}

// opener is a frame that opens a stream. credit > 0 means it uses flow
// control (a push's first TASK_UPDATE).
type opener struct {
	s      *stream
	f      outFrame
	credit int64
}

// message is a head frame plus body queued on a stream. head is nil when
// the head already went out as the stream's opener.
type message struct {
	head     []byte
	headSent bool
	body     []byte
	off      int
	end      bool
	done     chan error
}

// sendState is the per-stream part of the scheduler, guarded by wmu.
type sendState struct {
	level   int
	queue   []*message
	window  int64 // stream send window
	deficit int64
	inRing  bool
	opened  bool // the stream's first frame has been written
	dead    error
}

type sched struct {
	wmu     sync.Mutex
	wcond   *sync.Cond
	ctrl    []outFrame
	opens   []opener
	levels  [numLevels][]*stream
	connWin int64 // connection send window
	maxSend int   // peer's max_frame_size
	owed    [numLevels]int64
	boost   int // level getting a starvation quantum, or -1
	boostN  int64
	wclosed bool
	werr    error

	// sent counts payload bytes written per level, for tests.
	sent [numLevels]int64
}

func (c *Conn) initSched() {
	c.wcond = sync.NewCond(&c.wmu)
	c.connWin = int64(frame.DefaultConnWindow)
	c.maxSend = int(frame.DefaultMaxFrameSize)
	c.boost = -1
}

// sendControl queues a control frame.
func (c *Conn) sendControl(t frame.Type, f frame.Flags, streamID uint32, payload []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.wclosed {
		return c.werr
	}
	c.ctrl = append(c.ctrl, outFrame{typ: t, flags: f, stream: streamID, payload: payload})
	c.wcond.Signal()
	return nil
}

// queueOpenLocked queues a stream's opening frame and, if there is a body,
// the body as the stream's first message. end puts END_STREAM on the last
// frame. Callers hold c.mu, so openers from concurrent calls are queued in
// stream-ID order.
func (c *Conn) queueOpenLocked(s *stream, t frame.Type, head, body []byte, end bool, credit int64) (chan error, error) {
	done := make(chan error, 1)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.wclosed {
		return nil, c.werr
	}
	f := outFrame{typ: t, stream: s.id, payload: head}
	if len(body) == 0 {
		if end {
			f.flags = frame.FlagEndStream
		}
		f.done = done
	}
	c.opens = append(c.opens, opener{s: s, f: f, credit: credit})
	if len(body) > 0 {
		c.queueLocked(s, &message{body: body, headSent: true, end: end, done: done})
	}
	c.wcond.Signal()
	return done, nil
}

// queueMessage queues a head frame and its body on a stream that is
// already open.
func (c *Conn) queueMessage(s *stream, head, body []byte, end bool) (chan error, error) {
	done := make(chan error, 1)
	c.wmu.Lock()
	defer c.wmu.Unlock()
	if c.wclosed {
		return nil, c.werr
	}
	if s.send.dead != nil {
		return nil, s.send.dead
	}
	c.queueLocked(s, &message{head: head, body: body, end: end, done: done})
	c.wcond.Signal()
	return done, nil
}

func (c *Conn) queueLocked(s *stream, m *message) {
	s.send.queue = append(s.send.queue, m)
	if !s.send.inRing {
		s.send.inRing = true
		c.levels[s.send.level] = append(c.levels[s.send.level], s)
	}
}

// sendMessage queues a message on an open stream and waits until its last
// frame is written. Waiting keeps at most one message per stream queued.
func (c *Conn) sendMessage(ctx context.Context, s *stream, head, body []byte, end bool) error {
	done, err := c.queueMessage(s, head, body, end)
	if err != nil {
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

// dropSends discards what a stream still had to send.
func (c *Conn) dropSends(s *stream, err error) {
	c.wmu.Lock()
	var dones []chan error
	if s.send.dead == nil {
		s.send.dead = err
	}
	for _, m := range s.send.queue {
		dones = append(dones, m.done)
	}
	s.send.queue = nil
	c.removeFromRingLocked(s)
	// An opener not yet written is dropped too: the peer never sees the
	// stream, which is fine, since IDs only need to increase.
	kept := c.opens[:0]
	for _, o := range c.opens {
		if o.s == s {
			if o.f.done != nil {
				dones = append(dones, o.f.done)
			}
			continue
		}
		kept = append(kept, o)
	}
	clear(c.opens[len(kept):])
	c.opens = kept
	c.wmu.Unlock()
	for _, d := range dones {
		d <- err
	}
}

func (c *Conn) removeFromRingLocked(s *stream) {
	if !s.send.inRing {
		return
	}
	ring := c.levels[s.send.level]
	for i, x := range ring {
		if x == s {
			copy(ring[i:], ring[i+1:])
			ring[len(ring)-1] = nil
			c.levels[s.send.level] = ring[:len(ring)-1]
			break
		}
	}
	s.send.inRing = false
	s.send.deficit = 0
}

// closeSched stops the scheduler. Everything still queued fails with err;
// errFrame, if set, is the last frame written.
func (c *Conn) closeSched(err error, errFrame *outFrame) {
	c.wmu.Lock()
	var dones []chan error
	for _, f := range c.ctrl {
		if f.done != nil {
			dones = append(dones, f.done)
		}
	}
	for _, o := range c.opens {
		if o.f.done != nil {
			dones = append(dones, o.f.done)
		}
	}
	for l := range c.levels {
		for _, s := range c.levels[l] {
			for _, m := range s.send.queue {
				dones = append(dones, m.done)
			}
			s.send.queue = nil
			s.send.inRing = false
			s.send.dead = err
		}
		c.levels[l] = nil
	}
	c.ctrl, c.opens = nil, nil
	if errFrame != nil {
		c.ctrl = []outFrame{*errFrame}
	}
	c.wclosed = true
	c.werr = err
	c.wcond.Broadcast()
	c.wmu.Unlock()
	for _, d := range dones {
		d <- ErrClosed
	}
}

// ---------------------------------------------------------------- credit

// applyPeerHelloLocked raises the send windows by what the peer's HELLO
// adds over the defaults (§3.3). Callers hold c.mu.
func (c *Conn) applyPeerHelloLocked(h frame.Hello) {
	c.wmu.Lock()
	c.connWin += int64(h.ConnWindow) - int64(frame.DefaultConnWindow)
	delta := int64(h.StreamWindow) - int64(frame.DefaultStreamWindow)
	for _, s := range c.streams {
		s.send.window += delta
	}
	c.maxSend = int(h.MaxFrameSize)
	c.wcond.Signal()
	c.wmu.Unlock()
}

// onWindowUpdate adds send credit. A window above 2^31-1 is FLOW_CONTROL.
func (c *Conn) onWindowUpdate(streamID uint32, inc uint32) error {
	var s *stream
	if streamID != 0 {
		if s = c.stream(streamID); s == nil {
			return nil // a stream that already ended
		}
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	w := &c.connWin
	if s != nil {
		w = &s.send.window
	}
	*w += int64(inc)
	if *w > int64(frame.MaxWindow) {
		return &frame.Error{Code: frame.ErrFlowControl, Msg: "WINDOW_UPDATE takes the window above 2^31-1"}
	}
	c.wcond.Signal()
	return nil
}

// ---------------------------------------------------------------- picking

// picked is the frame the writer writes next.
type picked struct {
	f     outFrame
	level int // -1 for control and open frames
}

// eligibleLocked reports whether s can send its next frame now.
func (c *Conn) eligibleLocked(s *stream) bool {
	if !s.send.opened || len(s.send.queue) == 0 {
		return false
	}
	m := s.send.queue[0]
	if m.head != nil && !m.headSent {
		need := int64(len(m.head))
		return s.send.window >= need && c.connWin >= need
	}
	return s.send.window > 0 && c.connWin > 0
}

func (c *Conn) levelEligibleLocked(l int) bool {
	for _, s := range c.levels[l] {
		if c.eligibleLocked(s) {
			return true
		}
	}
	return false
}

// pickLocked chooses the next frame, or returns false if nothing can be
// sent now.
func (c *Conn) pickLocked() (picked, bool) {
	if len(c.ctrl) > 0 {
		f := c.ctrl[0]
		c.ctrl[0] = outFrame{}
		c.ctrl = c.ctrl[1:]
		return picked{f: f, level: -1}, true
	}
	if len(c.opens) > 0 {
		o := c.opens[0]
		if o.credit == 0 || (o.s.send.window >= o.credit && c.connWin >= o.credit) {
			c.opens[0] = opener{}
			c.opens = c.opens[1:]
			o.s.send.window -= o.credit
			c.connWin -= o.credit
			o.s.send.opened = true
			return picked{f: o.f, level: -1}, true
		}
	}

	level := -1
	if c.boost >= 0 && c.boostN > 0 && c.levelEligibleLocked(c.boost) {
		level = c.boost
	} else {
		c.boost = -1
		for l := 0; l < numLevels; l++ {
			if c.owed[l] >= starvationBytes && c.levelEligibleLocked(l) {
				c.boost, c.boostN, c.owed[l] = l, quantum, 0
				level = l
				break
			}
		}
		if level < 0 {
			for l := 0; l < numLevels; l++ {
				if c.levelEligibleLocked(l) {
					level = l
					c.owed[l] = 0
					break
				}
			}
		}
	}
	if level < 0 {
		return picked{}, false
	}

	// Deficit round-robin within the level.
	var s *stream
	for {
		ring := c.levels[level]
		cand := ring[0]
		if c.eligibleLocked(cand) {
			if cand.send.deficit <= 0 {
				cand.send.deficit += quantum
			}
			if cand.send.deficit > 0 {
				s = cand
				break
			}
		}
		copy(ring, ring[1:])
		ring[len(ring)-1] = cand
	}

	m := s.send.queue[0]
	f := outFrame{stream: s.id}
	if m.head != nil && !m.headSent {
		f.typ, f.payload = frame.TypeTaskUpdate, m.head
		m.headSent = true
		s.send.window -= int64(len(m.head))
		c.connWin -= int64(len(m.head))
	} else {
		n := min(int64(len(m.body)-m.off), int64(c.maxSend), s.send.window, c.connWin)
		f.typ, f.payload = frame.TypeData, m.body[m.off:m.off+int(n)]
		m.off += int(n)
		s.send.window -= n
		c.connWin -= n
	}
	complete := m.headSent && m.off == len(m.body)
	if complete {
		if m.end {
			f.flags = frame.FlagEndStream
		}
		f.done = m.done
		s.send.queue[0] = nil
		s.send.queue = s.send.queue[1:]
	}

	size := int64(len(f.payload) + frame.HeaderLen)
	c.sent[level] += int64(len(f.payload))
	s.send.deficit -= size
	if level == c.boost {
		c.boostN -= size
	}
	for l := level + 1; l < numLevels; l++ {
		if len(c.levels[l]) > 0 && c.levelEligibleLocked(l) {
			c.owed[l] += size
		}
	}
	switch {
	case len(s.send.queue) == 0:
		c.removeFromRingLocked(s)
	case s.send.deficit <= 0:
		ring := c.levels[level]
		copy(ring, ring[1:])
		ring[len(ring)-1] = s
	}
	return picked{f: f, level: level}, true
}

// ---------------------------------------------------------------- writer

// writeLoop writes one frame at a time. The bufio.Writer holds about one
// frame, so already-chosen bytes never pile up ahead of an urgent frame,
// and it flushes whenever the scheduler has nothing ready, which coalesces
// small frames into one segment (§4.3).
func (c *Conn) writeLoop() {
	defer c.nc.Close()
	bw := bufio.NewWriterSize(c.nc, frame.HeaderLen+int(frame.DefaultMaxFrameSize))
	var hdr [frame.HeaderLen]byte
	for {
		c.wmu.Lock()
		var p picked
		ok := false
		for {
			if p, ok = c.pickLocked(); ok || c.wclosed {
				break
			}
			if bw.Buffered() > 0 {
				c.wmu.Unlock()
				err := bw.Flush()
				c.wmu.Lock()
				if err != nil {
					c.wmu.Unlock()
					c.shutdown(err, nil)
					return
				}
				continue
			}
			c.wcond.Wait()
		}
		c.wmu.Unlock()
		if !ok {
			bw.Flush()
			return
		}
		f := p.f
		h := frame.Header{Version: frame.Version, Type: f.typ, Flags: f.flags, StreamID: f.stream, Length: uint32(len(f.payload))}
		_, err := bw.Write(h.AppendTo(hdr[:0]))
		if err == nil {
			_, err = bw.Write(f.payload)
		}
		// Trace before done: the sender may reuse the payload once told.
		if err == nil && c.cfg.Trace != nil {
			c.trace(true, h, f.payload, c.send)
		}
		if f.done != nil {
			f.done <- err
		}
		if err != nil {
			c.shutdown(err, nil)
			return
		}
	}
}
