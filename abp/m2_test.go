package abp_test

import (
	"bufio"
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/abpskills"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/codec"
	"github.com/evolutionnn/abp-agent-protocol/frame"
)

// slowConn limits how fast the server writes, like a narrow link. Every
// Write blocks for len/rate, so frames queue in the scheduler, where
// priority can reorder them.
type slowConn struct {
	net.Conn
	bytesPerSec float64
}

func (s slowConn) Write(p []byte) (int, error) {
	time.Sleep(time.Duration(float64(len(p)) / s.bytesPerSec * float64(time.Second)))
	return s.Conn.Write(p)
}

// startSlowServer serves the skills over a link of bytesPerSec.
func startSlowServer(t *testing.T, cfg abp.Config, bytesPerSec float64) string {
	t.Helper()
	srv := abp.NewServer(cfg)
	abpskills.Register(srv, skills.Default())
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			srv.ServeConn(slowConn{nc, bytesPerSec})
		}
	}()
	t.Cleanup(func() { ln.Close(); srv.Close() })
	return ln.Addr().String()
}

// TestPriorityOverBulk is the M1 demo problem: a high-priority token
// stream must not wait behind a low-priority 1 MiB blob. At 4 MB/s the blob
// takes about 250 ms; tokens come every 20 ms and must keep coming while
// the blob is in flight.
func TestPriorityOverBulk(t *testing.T) {
	addr := startSlowServer(t, abp.BenchConfig("b", frame.CodecMsgPack), 4e6)
	c, err := abp.Dial(ctxT(t), addr, abp.BenchConfig("a", frame.CodecMsgPack))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.PeerHello(ctxT(t)); err != nil {
		t.Fatal(err)
	}

	var blobDone time.Time
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		abpskills.Stream(ctxT(t), c, "blob", skills.Params{Size: 1 << 20}, func(skills.Update) error { return nil }, abp.WithPriority(7))
		blobDone = time.Now()
	}()
	time.Sleep(20 * time.Millisecond) // let the blob start
	var arrivals []time.Time
	err = abpskills.Stream(ctxT(t), c, "generate", skills.Params{Tokens: 10, TokenDelayMS: 20}, func(skills.Update) error {
		arrivals = append(arrivals, time.Now())
		return nil
	}, abp.WithPriority(0))
	if err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	var maxGap time.Duration
	for i := 1; i < len(arrivals); i++ {
		maxGap = max(maxGap, arrivals[i].Sub(arrivals[i-1]))
	}
	t.Logf("10 tokens over %v, largest gap %v; blob finished %v after the first token",
		arrivals[len(arrivals)-1].Sub(arrivals[0]), maxGap, blobDone.Sub(arrivals[0]))
	// FIFO would hold tokens 2..10 behind the whole blob (about 250 ms).
	if maxGap > 100*time.Millisecond {
		t.Errorf("a token waited %v behind the blob", maxGap)
	}
}

// TestFlowControlBlocksAndResumes: a server sending faster than the client
// reads stops at the stream window, and resumes when the client reads.
func TestFlowControlBlocksAndResumes(t *testing.T) {
	const update = 4096
	var sent atomic.Int64
	srv := abp.NewServer(abp.Config{AgentID: "b"})
	srv.HandleSkill("flood", "100 updates of 4 KiB", func(ctx context.Context, req *abp.Request, w *abp.UpdateWriter) error {
		data := make([]byte, update)
		for i := 1; i <= 100; i++ {
			if err := w.Update(ctx, abp.Update{Seq: uint32(i), Data: data, Binary: true, Final: i == 100}); err != nil {
				return err
			}
			sent.Add(1)
		}
		return nil
	})
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	c, err := abp.Dial(ctxT(t), ln.Addr().String(), abp.Config{AgentID: "a"}) // 64 KiB windows
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	call, err := c.Call(ctxT(t), "flood", frame.Params{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	// Each update is 4 KiB of payload plus a few bytes of head; a 64 KiB
	// window holds 15 of them.
	if n := sent.Load(); n < 10 || n > 16 {
		t.Fatalf("server sent %d updates before the client read anything, want about 15", n)
	}
	for i := 0; i < 100; i++ {
		u, err := call.Recv()
		if err != nil {
			t.Fatalf("update %d: %v", i+1, err)
		}
		if len(u.Data) != update {
			t.Fatalf("update %d has %d bytes", i+1, len(u.Data))
		}
	}
	if n := sent.Load(); n != 100 {
		t.Fatalf("server sent %d updates", n)
	}
}

// TestFlowControlViolation: a peer that sends beyond the window gets
// ERROR(FLOW_CONTROL). A raw server floods a client that is not reading:
// unread updates hold their credit, so the 64 KiB stream window runs out.
// (Body bytes are released as they are buffered, so the window is enforced
// on head frames the application has not taken yet.)
func TestFlowControlViolation(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c, err := abp.Dial(ctxT(t), ln.Addr().String(), abp.Config{AgentID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	nc, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	nc.SetDeadline(time.Now().Add(10 * time.Second))
	r := &rawConn{t: t, nc: nc, br: bufio.NewReader(nc)}
	r.readUntil(frame.TypeHello)
	r.write(frame.TypeHello, frame.FlagAck, 0, frame.DefaultHello("raw-server", frame.CodecMsgPack).AppendTo(nil))
	caps, _ := codec.MsgPack.Marshal(frame.Capabilities{})
	r.write(frame.TypeCapabilities, 0, 0, caps)

	if _, err := c.Call(ctxT(t), "anything", frame.Params{}, nil); err != nil {
		t.Fatal(err)
	}
	r.readUntil(frame.TypeTaskRequest)
	upd, _ := codec.MsgPack.Marshal(frame.TaskUpdate{Seq: 1, Bin: make([]byte, 8000)})
	for i := 0; i < 10; i++ { // about 80 KB into a 64 KiB window
		r.write(frame.TypeTaskUpdate, 0, 1, upd)
	}
	r.expectConnError(frame.ErrFlowControl)
	if err := c.Err(); err == nil {
		t.Fatal("client connection still open")
	}
}

// TestResetStorm: credit for data on streams this side resets is released,
// so after many resets mid-transfer the connection still carries a large
// transfer (§5, "Reset storm"). Without release-on-reset the 64 KiB
// connection window would leak away and the last transfer would stall.
func TestResetStorm(t *testing.T) {
	e := startServer(t, abp.Config{AgentID: "b", MaxStreams: 1024}, nil)
	c := dial(t, e, abp.Config{AgentID: "a"})
	for round := 0; round < 3; round++ {
		calls := make([]*abp.Call, 0, 300)
		for i := 0; i < 300; i++ {
			fp, _ := abpskills.ToFrame(skills.Params{Size: 256 << 10})
			call, err := c.Call(ctxT(t), "blob", fp, nil)
			if err != nil {
				t.Fatal(err)
			}
			calls = append(calls, call)
		}
		time.Sleep(50 * time.Millisecond) // let data arrive and be charged
		for _, call := range calls {
			call.Reset()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var got int
	err := abpskills.Stream(ctx, c, "blob", skills.Params{Size: 10 << 20}, func(u skills.Update) error { got += len(u.Data); return nil })
	if err != nil || got != 10<<20 {
		t.Fatalf("10 MiB after the reset storm: %d bytes, %v", got, err)
	}
}

// TestPush: a handler pushes a notification tied to its task; the client
// receives it in OnPush (§3.6).
func TestPush(t *testing.T) {
	srv := abp.NewServer(abp.Config{AgentID: "b"})
	srv.HandleSkill("job", "finishes and announces its artifact", func(ctx context.Context, req *abp.Request, w *abp.UpdateWriter) error {
		if err := w.Update(ctx, abp.Update{Seq: 1, Progress: 100, Data: []byte("done"), Final: true}); err != nil {
			return err
		}
		big := make([]byte, 50_000) // a push with a DATA body
		pw, err := req.Conn.Push(ctx, abp.Update{Seq: 1, Data: []byte("artifact ready"), RelatedStream: req.StreamID})
		if err != nil {
			return err
		}
		return pw.Update(ctx, abp.Update{Seq: 2, Data: big, Binary: true, RelatedStream: req.StreamID, Final: true})
	})
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })

	type pushResult struct {
		id      uint32
		updates []abp.Update
		err     error
	}
	got := make(chan pushResult, 1)
	c, err := abp.Dial(ctxT(t), ln.Addr().String(), abp.Config{AgentID: "a", OnPush: func(ctx context.Context, p *abp.PushStream) {
		r := pushResult{id: p.StreamID()}
		for {
			u, err := p.Recv(ctx)
			if err != nil {
				r.err = err
				break
			}
			r.updates = append(r.updates, u)
		}
		got <- r
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	call, err := c.Call(ctxT(t), "job", frame.Params{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if u, err := call.Recv(); err != nil || string(u.Data) != "done" {
		t.Fatalf("task: %q %v", u.Data, err)
	}
	select {
	case r := <-got:
		if r.id%2 != 0 {
			t.Errorf("push on stream %d, want an even (server) ID", r.id)
		}
		if len(r.updates) != 2 || string(r.updates[0].Data) != "artifact ready" || len(r.updates[1].Data) != 50_000 || !r.updates[1].Final {
			t.Fatalf("push updates: %d", len(r.updates))
		}
		if r.updates[0].RelatedStream != call.StreamID() {
			t.Errorf("related_stream %d, want %d", r.updates[0].RelatedStream, call.StreamID())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no push arrived")
	}
}

// TestPushRefused: a client without OnPush refuses pushes; the pushing
// side sees its stream reset.
func TestPushRefused(t *testing.T) {
	result := make(chan error, 1)
	srv := abp.NewServer(abp.Config{AgentID: "b"})
	srv.HandleSkill("job", "pushes", func(ctx context.Context, req *abp.Request, w *abp.UpdateWriter) error {
		w.Update(ctx, abp.Update{Seq: 1, Final: true})
		pw, err := req.Conn.Push(ctx, abp.Update{Seq: 1, Data: []byte("hello?")})
		if err != nil {
			result <- err
			return nil
		}
		select {
		case <-pw.Context().Done():
			result <- pw.Update(ctx, abp.Update{Seq: 2, Final: true})
		case <-time.After(5 * time.Second):
			result <- errors.New("push was not refused")
		}
		return nil
	})
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	c, err := abp.Dial(ctxT(t), ln.Addr().String(), abp.Config{AgentID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	call, _ := c.Call(ctxT(t), "job", frame.Params{}, nil)
	call.Recv()
	err = <-result
	var se *abp.StreamError
	if !errors.As(err, &se) || se.Code != frame.ErrRefusedStream || !se.Remote {
		t.Fatalf("pusher saw %v, want REFUSED_STREAM from the peer", err)
	}
}

// TestPipelinedBodyBeforeServerHello: a request body larger than the
// default window, sent before the server's HELLO raises the windows, still
// completes once the server's credit and HELLO arrive.
func TestPipelinedBodyBeforeServerHello(t *testing.T) {
	e := startServer(t, abp.BenchConfig("b", frame.CodecMsgPack), nil)
	c, err := abp.Dial(ctxT(t), e.addr, abp.BenchConfig("a", frame.CodecMsgPack))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	data := skills.MakePayload(512<<10, skills.Binary, 9)
	err = abpskills.Stream(ctxT(t), c, "echo", skills.Params{Data: data, DataKind: skills.Binary}, func(u skills.Update) error {
		if len(u.Data) != len(data) {
			return errors.New("wrong size")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
