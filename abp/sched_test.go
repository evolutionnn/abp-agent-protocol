package abp

import (
	"testing"

	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// Unit tests of the write scheduler (§5, "Unit: scheduler"). They drive
// pickLocked directly, without a network.

func testConn() *Conn {
	c := &Conn{cfg: Config{}.withDefaults(), streams: make(map[uint32]*stream)}
	c.initSched()
	c.connWin = 1 << 40 // effectively unlimited unless a test lowers it
	return c
}

func (c *Conn) testStream(id uint32, level uint8) *stream {
	s := c.newStreamLocked(id, level)
	s.send.opened = true
	s.send.window = 1 << 40
	c.streams[id] = s
	return s
}

func (c *Conn) queueBody(s *stream, n int) {
	c.queueLocked(s, &message{body: make([]byte, n), headSent: true, end: true, done: make(chan error, 1)})
}

func (c *Conn) queueHead(s *stream, n int) {
	c.queueLocked(s, &message{head: make([]byte, n), end: false, done: make(chan error, 1)})
}

// drain picks frames until nothing is ready and returns them.
func (c *Conn) drain(limit int) []picked {
	var out []picked
	for len(out) < limit {
		p, ok := c.pickLocked()
		if !ok {
			break
		}
		out = append(out, p)
	}
	return out
}

func TestControlPreemptsData(t *testing.T) {
	c := testConn()
	s := c.testStream(1, 0)
	c.queueBody(s, 100_000)
	c.pickLocked() // one DATA frame
	c.ctrl = append(c.ctrl, outFrame{typ: frame.TypePing})
	if p, _ := c.pickLocked(); p.f.typ != frame.TypePing {
		t.Fatalf("picked %s, want the queued PING first", p.f.typ)
	}
}

func TestStrictLevels(t *testing.T) {
	c := testConn()
	low := c.testStream(1, 7)
	high := c.testStream(3, 0)
	c.queueBody(low, 200_000)
	c.queueBody(high, 200_000)
	frames := c.drain(1000)
	var highDone bool
	for _, p := range frames {
		switch p.f.stream {
		case high.id:
			if highDone {
				t.Fatal("high-priority frame after it had finished")
			}
			if p.f.flags.Has(frame.FlagEndStream) {
				highDone = true
			}
		case low.id:
			if !highDone {
				t.Fatal("low-priority frame sent while the high-priority stream had data")
			}
		}
	}
	if !highDone {
		t.Fatal("high-priority stream never finished")
	}
}

// TestDRRByteFairness: at one level, a stream of 16 KiB DATA frames and a
// stream of 1 KiB head frames get about the same bytes, not the same frames.
func TestDRRByteFairness(t *testing.T) {
	c := testConn()
	bulk := c.testStream(1, 3)
	small := c.testStream(3, 3)
	c.queueBody(bulk, 4<<20)
	for i := 0; i < 2000; i++ {
		c.queueHead(small, 1024)
	}
	var bytes [2]int
	for _, p := range c.drain(400) {
		i := 0
		if p.f.stream == small.id {
			i = 1
		}
		bytes[i] += len(p.f.payload)
	}
	ratio := float64(bytes[1]) / float64(bytes[0])
	if ratio < 0.8 || ratio > 1.25 {
		t.Fatalf("bulk %d bytes, small %d bytes (ratio %.2f), want about equal", bytes[0], bytes[1], ratio)
	}
}

// TestStarvationProtection: a level-7 stream gets a quantum after 1 MiB of
// level-0 traffic, even though level 0 always has data.
func TestStarvationProtection(t *testing.T) {
	c := testConn()
	high := c.testStream(1, 0)
	low := c.testStream(3, 7)
	c.queueBody(high, 8<<20)
	c.queueBody(low, 1<<20)
	var highBytes int
	for _, p := range c.drain(10000) {
		if p.f.stream == low.id {
			if highBytes < starvationBytes {
				t.Fatalf("low level served after only %d high-priority bytes", highBytes)
			}
			if highBytes > starvationBytes+2*quantum {
				t.Fatalf("low level waited %d high-priority bytes, want about %d", highBytes, starvationBytes)
			}
			return
		}
		highBytes += len(p.f.payload)
	}
	t.Fatal("low level was never served")
}

// TestUrgentWaitsAtMostOneFrame: an urgent update queued while a bulk body
// is being sent goes out next.
func TestUrgentWaitsAtMostOneFrame(t *testing.T) {
	c := testConn()
	bulk := c.testStream(1, 7)
	urgent := c.testStream(3, 0)
	c.queueBody(bulk, 1<<20)
	c.drain(3)
	c.queueHead(urgent, 64)
	if p, _ := c.pickLocked(); p.f.stream != urgent.id {
		t.Fatalf("picked stream %d, want the urgent stream", p.f.stream)
	}
}

// TestParkedOnWindow: a stream whose window is smaller than its next
// TASK_UPDATE is parked, and the others keep sending.
func TestParkedOnWindow(t *testing.T) {
	c := testConn()
	stuck := c.testStream(1, 0)
	other := c.testStream(3, 5)
	stuck.send.window = 12
	c.queueHead(stuck, 50)
	c.queueBody(other, 100_000)
	for _, p := range c.drain(100) {
		if p.f.stream == stuck.id {
			t.Fatal("picked a 50-byte head with a 12-byte window")
		}
	}
	stuck.send.window += 100
	if p, _ := c.pickLocked(); p.f.stream != stuck.id {
		t.Fatalf("after the window grew, picked stream %d", p.f.stream)
	}
}

// TestDataChunkedToWindow: DATA needs only one byte of window; the chunk is
// cut to fit both windows.
func TestDataChunkedToWindow(t *testing.T) {
	c := testConn()
	s := c.testStream(1, 0)
	s.send.window = 1000
	c.connWin = 700
	c.queueBody(s, 100_000)
	p, ok := c.pickLocked()
	if !ok || len(p.f.payload) != 700 {
		t.Fatalf("chunk of %d bytes, want 700 (the connection window)", len(p.f.payload))
	}
	if _, ok := c.pickLocked(); ok {
		t.Fatal("sent with an empty connection window")
	}
}

// TestOpenerNeedsNoCredit: a TASK_REQUEST goes out with both windows at 0
// (§3.5); a push opener waits for credit.
func TestOpenerNeedsNoCredit(t *testing.T) {
	c := testConn()
	c.connWin = 0
	req := c.newStreamLocked(1, 5)
	if _, err := c.queueOpenLocked(req, frame.TypeTaskRequest, []byte("req"), nil, true, 0); err != nil {
		t.Fatal(err)
	}
	if p, ok := c.pickLocked(); !ok || p.f.typ != frame.TypeTaskRequest || !p.f.flags.Has(frame.FlagEndStream) {
		t.Fatalf("TASK_REQUEST not sent with no credit: %+v %v", p.f, ok)
	}
	push := c.newStreamLocked(3, 5)
	c.queueOpenLocked(push, frame.TypeTaskUpdate, []byte("push"), nil, false, 4)
	if _, ok := c.pickLocked(); ok {
		t.Fatal("push opener sent with no credit")
	}
	c.connWin = 100
	if p, ok := c.pickLocked(); !ok || p.f.typ != frame.TypeTaskUpdate || p.f.flags.Has(frame.FlagEndStream) {
		t.Fatalf("push opener: %+v %v", p.f, ok)
	}
}

// TestBodyWaitsForOpener: a body is never sent before its stream's opening
// frame.
func TestBodyWaitsForOpener(t *testing.T) {
	c := testConn()
	s := c.newStreamLocked(1, 0)
	s.send.window = 1 << 20
	c.ctrl = append(c.ctrl, outFrame{typ: frame.TypePing})
	c.queueOpenLocked(s, frame.TypeTaskRequest, []byte("req"), make([]byte, 50_000), true, 0)
	frames := c.drain(10)
	if frames[0].f.typ != frame.TypePing || frames[1].f.typ != frame.TypeTaskRequest || frames[2].f.typ != frame.TypeData {
		t.Fatalf("order: %s %s %s", frames[0].f.typ, frames[1].f.typ, frames[2].f.typ)
	}
	last := frames[len(frames)-1].f
	if !last.flags.Has(frame.FlagEndStream) || frames[1].f.flags.Has(frame.FlagEndStream) {
		t.Fatal("END_STREAM must be on the last DATA frame only")
	}
}

// TestPeerHelloRaisesWindows: windows of streams opened before the peer's
// HELLO grow by the difference (§3.3).
func TestPeerHelloRaisesWindows(t *testing.T) {
	c := testConn()
	c.connWin = int64(frame.DefaultConnWindow)
	s := c.newStreamLocked(1, 5)
	c.streams[1] = s
	if s.send.window != int64(frame.DefaultStreamWindow) {
		t.Fatalf("initial window %d", s.send.window)
	}
	c.applyPeerHelloLocked(frame.Hello{MaxFrameSize: 32768, StreamWindow: 1 << 20, ConnWindow: 3 << 20})
	if s.send.window != 1<<20 || c.connWin != 3<<20 || c.maxSend != 32768 {
		t.Fatalf("after HELLO: stream %d, conn %d, frame %d", s.send.window, c.connWin, c.maxSend)
	}
	c.peer = &frame.Hello{StreamWindow: 1 << 20}
	if s2 := c.newStreamLocked(3, 5); s2.send.window != 1<<20 {
		t.Fatalf("new stream window %d, want the peer's 1 MiB", s2.send.window)
	}
}

func TestPriorityOff(t *testing.T) {
	c := testConn()
	c.cfg.DisablePriority = true
	if s := c.newStreamLocked(1, 7); s.send.level != 0 {
		t.Fatalf("level %d with priority off", s.send.level)
	}
}
