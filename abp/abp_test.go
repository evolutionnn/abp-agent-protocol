package abp_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/abpskills"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/codec"
	"github.com/evolutionnn/abp-agent-protocol/frame"
	"github.com/evolutionnn/abp-agent-protocol/internal/tlsutil"
)

// watched reports how each Run of the wrapped skill ended, so tests can see
// cancellation on the server side.
type watched struct {
	skills.Skill
	done chan error
}

func (w watched) Run(ctx context.Context, p skills.Params, emit skills.Emit) error {
	err := w.Skill.Run(ctx, p, emit)
	select {
	case w.done <- err:
	default:
	}
	return err
}

type env struct {
	srv      *abp.Server
	addr     string
	progress chan error
}

func startServer(t *testing.T, cfg abp.Config, tlsCfg *tls.Config) *env {
	t.Helper()
	e := &env{progress: make(chan error, 16)}
	e.srv = abp.NewServer(cfg)
	reg := skills.Default()
	reg["progress"] = watched{skills.Progress{}, e.progress}
	abpskills.Register(e.srv, reg)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if tlsCfg != nil {
		ln = tls.NewListener(ln, tlsCfg)
	}
	e.addr = ln.Addr().String()
	go e.srv.Serve(ln)
	t.Cleanup(func() { e.srv.Close() })
	return e
}

func dial(t *testing.T, e *env, cfg abp.Config) *abp.Conn {
	t.Helper()
	c, err := abp.Dial(ctxT(t), e.addr, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

var codecs = []frame.Codec{frame.CodecMsgPack, frame.CodecJSON}

func TestHandshakeAndCapabilities(t *testing.T) {
	for _, cd := range codecs {
		t.Run(cd.String(), func(t *testing.T) {
			e := startServer(t, abp.BenchConfig("agent-b", cd), nil)
			c := dial(t, e, abp.Config{AgentID: "agent-a", Codec: cd})
			caps, err := c.PeerCapabilities(ctxT(t))
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"blob", "echo", "generate", "progress"}
			if len(caps) != len(want) {
				t.Fatalf("capabilities: %+v", caps)
			}
			for i, s := range caps {
				if s.Name != want[i] || s.Desc == "" {
					t.Errorf("skill %d = %+v", i, s)
				}
			}
			h, err := c.PeerHello(ctxT(t))
			if err != nil || h.AgentID != "agent-b" || h.MaxStreams != 1024 || h.Codec != cd {
				t.Errorf("peer HELLO = %+v, %v", h, err)
			}
		})
	}
}

// TestEquivalence checks §5: what arrives over ABP hashes to the same value
// as a direct run of the skill, for both codecs, including payloads that
// travel as DATA bodies in both directions.
func TestEquivalence(t *testing.T) {
	cases := []struct {
		skill string
		p     skills.Params
	}{
		{"echo", skills.Params{Data: []byte("hello")}},
		{"echo", skills.Params{Data: skills.MakePayload(frame.InlineMax, skills.Binary, 1), DataKind: skills.Binary}},   // inline
		{"echo", skills.Params{Data: skills.MakePayload(frame.InlineMax+1, skills.Binary, 2), DataKind: skills.Binary}}, // body
		{"echo", skills.Params{Data: skills.MakePayload(1<<20, skills.Text, 3)}},                                        // 1 MiB both ways
		{"blob", skills.Params{Size: 1 << 20}},
		{"blob", skills.Params{Size: 0}},
		{"generate", skills.Params{Tokens: 30}},
		{"progress", skills.Params{Steps: 5, StepDelayMS: 1}},
	}
	for _, cd := range codecs {
		t.Run(cd.String(), func(t *testing.T) {
			e := startServer(t, abp.Config{AgentID: "b", Codec: cd}, nil)
			c := dial(t, e, abp.Config{AgentID: "a", Codec: cd})
			for _, tc := range cases {
				want, err := skills.Expected(context.Background(), skills.Default()[tc.skill], tc.p)
				if err != nil {
					t.Fatal(err)
				}
				d := skills.NewDigest()
				if err := abpskills.Stream(ctxT(t), c, tc.skill, tc.p, func(u skills.Update) error { d.Add(u); return nil }); err != nil {
					t.Fatalf("%s (%d bytes): %v", tc.skill, len(tc.p.Data), err)
				}
				if got := d.Sum(); got != want {
					t.Errorf("%s (%d bytes): digest differs after %d updates", tc.skill, len(tc.p.Data), d.Count())
				}
			}
		})
	}
}

// TestConcurrentCalls runs many tasks at once over one connection. With the
// server's default limit of 100 streams, the client must wait for free
// slots instead of being refused.
func TestConcurrentCalls(t *testing.T) {
	for _, maxStreams := range []uint32{100, 1024} {
		e := startServer(t, abp.Config{AgentID: "b", MaxStreams: maxStreams}, nil)
		c := dial(t, e, abp.Config{AgentID: "a"})
		const n = 300
		var wg sync.WaitGroup
		errs := make(chan error, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var count int
				err := abpskills.Stream(ctxT(t), c, "generate", skills.Params{Tokens: 5, TokenDelayMS: 5}, func(skills.Update) error { count++; return nil })
				if err == nil && count != 5 {
					err = errors.New("wrong token count")
				}
				if err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("max_streams %d: %v", maxStreams, err)
		}
	}
}

func TestContextCancelResetsStream(t *testing.T) {
	e := startServer(t, abp.Config{AgentID: "b"}, nil)
	c := dial(t, e, abp.Config{AgentID: "a"})
	ctx, cancel := context.WithCancel(ctxT(t))
	var n int
	err := abpskills.Stream(ctx, c, "progress", skills.Params{Steps: 1000, StepDelayMS: 5}, func(skills.Update) error {
		if n++; n == 2 {
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("client: %v, want context.Canceled", err)
	}
	select {
	case serr := <-e.progress:
		if !errors.Is(serr, context.Canceled) {
			t.Fatalf("server task ended with %v", serr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server task was not cancelled")
	}
	// The connection survives a reset stream.
	if err := abpskills.Stream(ctxT(t), c, "generate", skills.Params{Tokens: 2}, func(skills.Update) error { return nil }); err != nil {
		t.Fatalf("call after reset: %v", err)
	}
}

func TestCancelFrame(t *testing.T) {
	e := startServer(t, abp.Config{AgentID: "b"}, nil)
	c := dial(t, e, abp.Config{AgentID: "a"})
	fp, body := abpskills.ToFrame(skills.Params{Steps: 1000, StepDelayMS: 5})
	call, err := c.Call(ctxT(t), "progress", fp, body)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := call.Recv(); err != nil {
		t.Fatal(err)
	}
	if err := call.Cancel("user aborted"); err != nil {
		t.Fatal(err)
	}
	for {
		_, err = call.Recv()
		if err != nil {
			break
		}
	}
	var se *abp.StreamError
	if !errors.As(err, &se) || se.Code != frame.ErrCancelled || !se.Remote {
		t.Fatalf("after CANCEL: %v, want a CANCELLED stream error from the peer", err)
	}
}

func TestStreamErrors(t *testing.T) {
	e := startServer(t, abp.Config{AgentID: "b"}, nil)
	c := dial(t, e, abp.Config{AgentID: "a"})
	check := func(name, skill string, p skills.Params, want frame.ErrCode) {
		t.Helper()
		err := abpskills.Stream(ctxT(t), c, skill, p, func(skills.Update) error { return nil })
		var se *abp.StreamError
		if !errors.As(err, &se) || se.Code != want || !se.Remote {
			t.Errorf("%s: %v, want %s from the peer", name, err, want)
		}
	}
	check("unknown skill", "nope", skills.Params{}, frame.ErrUnknownSkill)
	check("invalid params", "blob", skills.Params{Size: skills.MaxSize + 1}, frame.ErrInternal)
	// Errors end only their stream.
	if err := abpskills.Stream(ctxT(t), c, "echo", skills.Params{Data: []byte("x")}, func(skills.Update) error { return nil }); err != nil {
		t.Fatalf("call after stream errors: %v", err)
	}
}

func TestPing(t *testing.T) {
	e := startServer(t, abp.Config{AgentID: "b"}, nil)
	c := dial(t, e, abp.Config{AgentID: "a"})
	rtt, err := c.Ping(ctxT(t))
	// On Windows the clock may report 0 for a loopback round trip.
	if err != nil || rtt < 0 || rtt > 5*time.Second {
		t.Fatalf("ping: %v, %v", rtt, err)
	}
}

func TestTLS(t *testing.T) {
	pair, err := tlsutil.SelfSigned()
	if err != nil {
		t.Fatal(err)
	}
	e := startServer(t, abp.Config{AgentID: "b"}, pair.Server)
	c := dial(t, e, abp.Config{AgentID: "a", TLS: pair.Client})
	d := skills.NewDigest()
	if err := abpskills.Stream(ctxT(t), c, "blob", skills.Params{Size: 100_000}, func(u skills.Update) error { d.Add(u); return nil }); err != nil {
		t.Fatal(err)
	}
	if want, _ := skills.Expected(context.Background(), skills.Blob{}, skills.Params{Size: 100_000}); d.Sum() != want {
		t.Fatal("blob over TLS differs")
	}
}

func TestServerCloseFailsCalls(t *testing.T) {
	before := runtime.NumGoroutine()
	e := startServer(t, abp.Config{AgentID: "b"}, nil)
	c, err := abp.Dial(ctxT(t), e.addr, abp.Config{AgentID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	fp, _ := abpskills.ToFrame(skills.Params{Steps: 1000, StepDelayMS: 10})
	call, err := c.Call(ctxT(t), "progress", fp, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := call.Recv(); err != nil {
		t.Fatal(err)
	}
	e.srv.Close()
	for {
		if _, err = call.Recv(); err != nil {
			break
		}
	}
	if errors.Is(err, io.EOF) {
		t.Fatal("call ended cleanly after the server closed")
	}
	select {
	case <-c.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("client connection did not notice the close")
	}
	// Every goroutine of both sides exits.
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > before+2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if n := runtime.NumGoroutine(); n > before+2 {
		buf := make([]byte, 1<<16)
		t.Fatalf("%d goroutines before, %d after:\n%s", before, n, buf[:runtime.Stack(buf, true)])
	}
}

// ---------------------------------------------------------------- raw peer

// rawConn speaks ABP frame by frame, to test how the server handles
// protocol violations and pipelining.
type rawConn struct {
	t  *testing.T
	nc net.Conn
	br *bufio.Reader
}

func rawDial(t *testing.T, e *env) *rawConn {
	nc, err := net.Dial("tcp", e.addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	nc.SetDeadline(time.Now().Add(10 * time.Second))
	return &rawConn{t: t, nc: nc, br: bufio.NewReader(nc)}
}

func (r *rawConn) write(typ frame.Type, flags frame.Flags, stream uint32, payload []byte) {
	r.t.Helper()
	if err := frame.WriteFrame(r.nc, typ, flags, stream, payload); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rawConn) read() (frame.Header, []byte) {
	r.t.Helper()
	h, p, err := frame.ReadFrame(r.br, 1<<20)
	if err != nil {
		r.t.Fatalf("read: %v", err)
	}
	return h, p
}

// readUntil skips frames until one of type typ arrives.
func (r *rawConn) readUntil(typ frame.Type) (frame.Header, []byte) {
	r.t.Helper()
	for {
		h, p := r.read()
		if h.Type == typ {
			return h, p
		}
	}
}

func (r *rawConn) hello() {
	r.write(frame.TypeHello, 0, 0, frame.DefaultHello("raw", frame.CodecMsgPack).AppendTo(nil))
}

func (r *rawConn) request(stream uint32, req frame.TaskRequest, flags frame.Flags) {
	r.t.Helper()
	p, err := codec.MsgPack.Marshal(req)
	if err != nil {
		r.t.Fatal(err)
	}
	r.write(frame.TypeTaskRequest, flags, stream, p)
}

func (r *rawConn) expectConnError(want frame.ErrCode) {
	r.t.Helper()
	h, p := r.readUntil(frame.TypeError)
	code, msg, err := frame.ParseError(p)
	if err != nil || h.StreamID != 0 || code != want {
		r.t.Fatalf("ERROR on stream %d: %s %q (%v), want %s", h.StreamID, code, msg, err, want)
	}
	if _, _, err := frame.ReadFrame(r.br, 1<<20); !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
		var ne net.Error
		if !errors.As(err, &ne) {
			r.t.Fatalf("after ERROR: %v, want the connection closed", err)
		}
	}
}

func TestPipelinedRequestBeforeServerHello(t *testing.T) {
	e := startServer(t, abp.Config{AgentID: "b"}, nil)
	r := rawDial(t, e)
	// HELLO and a request in one go, before reading anything (§3.3).
	r.hello()
	r.request(1, frame.TaskRequest{Skill: "echo", Priority: 5, Params: frame.Params{Text: "pipelined"}}, frame.FlagEndStream)
	h, p := r.read()
	if h.Type != frame.TypeHello || !h.Flags.Has(frame.FlagAck) {
		t.Fatalf("first frame %s %s, want HELLO+ACK", h.Type, h.Flags)
	}
	if _, err := frame.ParseHello(p); err != nil {
		t.Fatal(err)
	}
	if h, _ = r.read(); h.Type != frame.TypeCapabilities {
		t.Fatalf("second frame %s, want CAPABILITIES", h.Type)
	}
	h, p = r.readUntil(frame.TypeTaskUpdate)
	var u frame.TaskUpdate
	if err := codec.MsgPack.Unmarshal(p, &u); err != nil || u.Text != "pipelined" || h.StreamID != 1 || !h.Flags.Has(frame.FlagEndStream) {
		t.Fatalf("update %+v on stream %d (%s), %v", u, h.StreamID, h.Flags, err)
	}
}

func TestProtocolViolations(t *testing.T) {
	e := startServer(t, abp.Config{AgentID: "b"}, nil)

	t.Run("wrong version", func(t *testing.T) {
		r := rawDial(t, e)
		bad := frame.AppendFrame(nil, frame.TypeHello, 0, 0, frame.DefaultHello("x", 0).AppendTo(nil))
		bad[0] = 2
		r.nc.Write(bad)
		r.expectConnError(frame.ErrUnsupportedVersion)
	})
	t.Run("first frame not HELLO", func(t *testing.T) {
		r := rawDial(t, e)
		r.write(frame.TypePing, 0, 0, make([]byte, 8))
		r.expectConnError(frame.ErrProtocol)
	})
	t.Run("unknown codec", func(t *testing.T) {
		r := rawDial(t, e)
		h := frame.DefaultHello("x", 0).AppendTo(nil)
		h[0] = 7
		r.write(frame.TypeHello, 0, 0, h)
		r.expectConnError(frame.ErrUnsupportedCodec)
	})
	t.Run("frame too large", func(t *testing.T) {
		r := rawDial(t, e)
		r.hello()
		r.write(frame.TypeData, 0, 1, make([]byte, frame.DefaultMaxFrameSize+1))
		r.expectConnError(frame.ErrFrameSize)
	})
	t.Run("stream IDs must increase", func(t *testing.T) {
		r := rawDial(t, e)
		r.hello()
		r.request(5, frame.TaskRequest{Skill: "echo"}, frame.FlagEndStream)
		r.request(3, frame.TaskRequest{Skill: "echo"}, frame.FlagEndStream)
		r.expectConnError(frame.ErrProtocol)
	})
	t.Run("DATA without a body", func(t *testing.T) {
		r := rawDial(t, e)
		r.hello()
		r.request(1, frame.TaskRequest{Skill: "progress", Params: frame.Params{Steps: 1000, StepDelayMS: 10}}, frame.FlagEndStream)
		r.write(frame.TypeData, 0, 1, []byte("unexpected"))
		h, p := r.readUntil(frame.TypeRstStream)
		if code, _ := frame.ParseRstStream(p); h.StreamID != 1 || code != frame.ErrProtocol {
			t.Fatalf("RST_STREAM %s on stream %d, want PROTOCOL on 1", code, h.StreamID)
		}
	})
	t.Run("streams beyond max_streams are refused", func(t *testing.T) {
		r := rawDial(t, e)
		r.hello()
		long := frame.TaskRequest{Skill: "progress", Params: frame.Params{Steps: 1000, StepDelayMS: 50}}
		for i := uint32(0); i <= frame.DefaultMaxStreams; i++ {
			r.request(2*i+1, long, frame.FlagEndStream)
		}
		h, p := r.readUntil(frame.TypeRstStream)
		code, _ := frame.ParseRstStream(p)
		if want := 2*frame.DefaultMaxStreams + 1; h.StreamID != want || code != frame.ErrRefusedStream {
			t.Fatalf("RST_STREAM %s on stream %d, want REFUSED_STREAM on %d", code, h.StreamID, want)
		}
	})
	t.Run("PING is answered", func(t *testing.T) {
		r := rawDial(t, e)
		r.hello()
		data := []byte("abcdefgh")
		r.write(frame.TypePing, 0, 0, data)
		h, p := r.readUntil(frame.TypePing)
		if !h.Flags.Has(frame.FlagAck) || !bytes.Equal(p, data) {
			t.Fatalf("PING reply %s %q", h.Flags, p)
		}
	})
}
