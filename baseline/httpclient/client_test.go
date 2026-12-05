package httpclient_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpclient"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpconf"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpserver"
	"github.com/evolutionnn/abp-agent-protocol/baseline/jsonrpc"
	"github.com/evolutionnn/abp-agent-protocol/internal/tlsutil"
)

type mode struct {
	name  string
	proto httpconf.Proto
	tls   bool
	major int // HTTP major version the server must see
}

var modes = []mode{
	{"h1", httpconf.H1, false, 1},
	{"h1-tls", httpconf.H1, true, 1},
	{"h2", httpconf.H2, true, 2},
	{"h2c", httpconf.H2C, false, 2},
}

// watched wraps a skill and reports the error each Run returns, so tests
// can see on the server side that a task was cancelled.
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
	client    *httpclient.Client
	server    *httpserver.Server
	progress  chan error
	wrongProt atomic.Int64
}

func start(t *testing.T, m mode, pool int) *env {
	t.Helper()
	e := &env{progress: make(chan error, 16)}
	reg := skills.Default()
	reg["progress"] = watched{skills.Progress{}, e.progress}
	e.server = httpserver.New(reg)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != m.major {
			e.wrongProt.Add(1)
		}
		e.server.ServeHTTP(w, r)
	})

	var pair *tlsutil.Pair
	if m.tls {
		var err error
		if pair, err = tlsutil.SelfSigned(); err != nil {
			t.Fatal(err)
		}
	}
	var srvTLS, cliTLS *tls.Config
	if pair != nil {
		srvTLS, cliTLS = pair.Server, pair.Client
	}
	srv, err := httpserver.NewHTTPServer(handler, m.proto, srvTLS)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go httpserver.Serve(srv, ln)
	t.Cleanup(func() { srv.Close() })

	e.client, err = httpclient.New(httpclient.Config{
		Proto: m.proto, Addr: ln.Addr().String(), TLS: cliTLS, H1Pool: pool,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.client.Close)
	t.Cleanup(func() {
		if n := e.wrongProt.Load(); n > 0 {
			t.Errorf("%d requests arrived with the wrong HTTP version", n)
		}
	})
	return e
}

func ctxT(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func forModes(t *testing.T, f func(t *testing.T, m mode)) {
	for _, m := range modes {
		t.Run(m.name, func(t *testing.T) { f(t, m) })
	}
}

func TestEcho(t *testing.T) {
	forModes(t, func(t *testing.T, m mode) {
		e := start(t, m, 0)
		for _, c := range []struct {
			size int
			kind skills.Kind
		}{{64, skills.Text}, {1024, skills.Text}, {100_000, skills.Binary}, {1 << 20, skills.Text}} {
			data := skills.MakePayload(c.size, c.kind, 9)
			u, err := e.client.Call(ctxT(t), "echo", skills.Params{Data: data, DataKind: c.kind})
			if err != nil {
				t.Fatalf("%d %s: %v", c.size, c.kind, err)
			}
			if !bytes.Equal(u.Data, data) || !u.Final || u.Seq != 1 {
				t.Fatalf("%d %s: got %d bytes, final=%v seq=%d", c.size, c.kind, len(u.Data), u.Final, u.Seq)
			}
		}
	})
}

func TestBlob(t *testing.T) {
	forModes(t, func(t *testing.T, m mode) {
		e := start(t, m, 0)
		u, err := e.client.Call(ctxT(t), "blob", skills.Params{Size: 1 << 20})
		if err != nil {
			t.Fatal(err)
		}
		if want := skills.MakePayload(1<<20, skills.Binary, skills.BlobSeed); !bytes.Equal(u.Data, want) {
			t.Fatalf("blob: got %d bytes, not the expected payload", len(u.Data))
		}
	})
}

// TestEquivalence checks that what arrives over HTTP hashes to the same
// value as a direct run of the skill (§5, Equivalence).
func TestEquivalence(t *testing.T) {
	cases := []struct {
		skill  string
		params skills.Params
	}{
		{"generate", skills.Params{Tokens: 25}},
		{"echo", skills.Params{Data: skills.MakePayload(20_000, skills.Binary, 3), DataKind: skills.Binary}},
		{"blob", skills.Params{Size: 300_000, Kind: skills.Text}},
		{"progress", skills.Params{Steps: 5, StepDelayMS: 1}},
	}
	forModes(t, func(t *testing.T, m mode) {
		e := start(t, m, 0)
		for _, c := range cases {
			want, err := skills.Expected(context.Background(), skills.Default()[c.skill], c.params)
			if err != nil {
				t.Fatal(err)
			}
			d := skills.NewDigest()
			err = e.client.Stream(ctxT(t), c.skill, c.params, func(u skills.Update) error {
				d.Add(u)
				return nil
			})
			if err != nil {
				t.Fatalf("%s: %v", c.skill, err)
			}
			if got := d.Sum(); got != want {
				t.Errorf("%s: digest %s after %d updates, want %s", c.skill, got[:12], d.Count(), want[:12])
			}
		}
	})
}

// TestStreamIsIncremental checks that updates arrive as they are produced,
// not all at once when the task ends.
func TestStreamIsIncremental(t *testing.T) {
	forModes(t, func(t *testing.T, m mode) {
		e := start(t, m, 0)
		start := time.Now()
		var first time.Duration
		err := e.client.Stream(ctxT(t), "generate", skills.Params{Tokens: 4, TokenDelayMS: 100}, func(u skills.Update) error {
			if u.Seq == 1 {
				first = time.Since(start)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		total := time.Since(start)
		if first > total/2 {
			t.Errorf("first token after %v of %v: updates are being buffered", first, total)
		}
	})
}

func TestCancel(t *testing.T) {
	forModes(t, func(t *testing.T, m mode) {
		e := start(t, m, 0)
		ctx, cancel := context.WithCancel(ctxT(t))
		var n int
		err := e.client.Stream(ctx, "progress", skills.Params{Steps: 1000, StepDelayMS: 5}, func(u skills.Update) error {
			n++
			if n == 2 {
				cancel()
			}
			return nil
		})
		if err == nil {
			t.Fatal("cancelled stream returned nil")
		}
		select {
		case serr := <-e.progress:
			if !errors.Is(serr, context.Canceled) {
				t.Fatalf("server task ended with %v, want context.Canceled", serr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("server task was not cancelled")
		}
	})
}

func TestErrors(t *testing.T) {
	forModes(t, func(t *testing.T, m mode) {
		e := start(t, m, 0)
		ctx := ctxT(t)
		code := func(err error) int {
			var je *jsonrpc.Error
			if errors.As(err, &je) {
				return je.Code
			}
			t.Fatalf("err = %v, want a *jsonrpc.Error", err)
			return 0
		}
		_, err := e.client.Call(ctx, "nope", skills.Params{})
		if c := code(err); c != jsonrpc.CodeMethodNotFound {
			t.Errorf("unknown skill: code %d", c)
		}
		err = e.client.Stream(ctx, "nope", skills.Params{}, func(skills.Update) error { return nil })
		if c := code(err); c != jsonrpc.CodeMethodNotFound {
			t.Errorf("unknown skill (stream): code %d", c)
		}
		_, err = e.client.Call(ctx, "blob", skills.Params{Size: -1})
		if c := code(err); c != jsonrpc.CodeInvalidParams {
			t.Errorf("bad params: code %d", c)
		}
		err = e.client.Stream(ctx, "blob", skills.Params{Size: -1}, func(skills.Update) error { return nil })
		if c := code(err); c != jsonrpc.CodeInvalidParams {
			t.Errorf("bad params (stream): code %d", c)
		}
		_, err = e.client.Call(ctx, "generate", skills.Params{Tokens: 3})
		if c := code(err); c != jsonrpc.CodeInvalidRequest {
			t.Errorf("unary call to a streaming skill: code %d", c)
		}
	})
}

func TestEvents(t *testing.T) {
	forModes(t, func(t *testing.T, m mode) {
		e := start(t, m, 0)
		ctx, cancel := context.WithCancel(ctxT(t))
		defer cancel()
		ready := make(chan struct{})
		got := make(chan jsonrpc.Event, 4)
		done := make(chan error, 1)
		go func() {
			done <- e.client.Subscribe(ctx, func() { close(ready) }, func(ev jsonrpc.Event) error {
				got <- ev
				return nil
			})
		}()
		select {
		case <-ready:
		case err := <-done:
			t.Fatalf("subscribe: %v", err)
		}
		if n, err := e.server.Publish(jsonrpc.Event{
			Update:      jsonrpc.Update{Seq: 1, Text: "artifact ready", Final: true},
			RelatedTask: 5,
		}); err != nil || n != 1 {
			t.Fatalf("publish reached %d subscribers, err %v", n, err)
		}
		select {
		case ev := <-got:
			if ev.Text != "artifact ready" || ev.RelatedTask != 5 {
				t.Errorf("event = %+v", ev)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("event did not arrive")
		}
		cancel()
		<-done
	})
}

// TestConnectionCount checks §4.5: h2 multiplexes everything on one TCP
// connection, and h1 never opens more than its pool.
func TestConnectionCount(t *testing.T) {
	const concurrency = 50
	forModes(t, func(t *testing.T, m mode) {
		e := start(t, m, 0)
		ctx := ctxT(t)
		if err := e.client.Warmup(ctx); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		errs := make(chan error, concurrency)
		for i := 0; i < concurrency; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := e.client.Stream(ctx, "generate", skills.Params{Tokens: 5, TokenDelayMS: 10}, func(skills.Update) error { return nil })
				if err != nil {
					errs <- err
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		limit := int64(1)
		if m.proto == httpconf.H1 {
			limit = httpconf.DefaultH1Pool
		}
		if d := e.client.Dials(); d < 1 || d > limit {
			t.Errorf("%d TCP connections for %d concurrent tasks, want 1..%d", d, concurrency, limit)
		}
	})
}

// A finished SSE stream must leave its connection reusable. Before the fix,
// Stream closed the body before reading its end, so h1 dialled a new
// connection for every streamed task (found by abpbench).
func TestStreamReusesConnection(t *testing.T) {
	forModes(t, func(t *testing.T, m mode) {
		e := start(t, m, 0)
		ctx := ctxT(t)
		for i := 0; i < 20; i++ {
			err := e.client.Stream(ctx, "generate", skills.Params{Tokens: 3}, func(skills.Update) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
		}
		if d := e.client.Dials(); d != 1 {
			t.Errorf("%d TCP connections for 20 sequential streams, want 1", d)
		}
	})
}

func TestConfigChecks(t *testing.T) {
	pair, err := tlsutil.SelfSigned()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := httpclient.New(httpclient.Config{Proto: httpconf.H2, Addr: "x:1"}); err == nil {
		t.Error("h2 without TLS was accepted")
	}
	if _, err := httpclient.New(httpclient.Config{Proto: httpconf.H2C, Addr: "x:1", TLS: pair.Client}); err == nil {
		t.Error("h2c with TLS was accepted")
	}
	if _, err := httpserver.NewHTTPServer(http.NotFoundHandler(), httpconf.H2, nil); err == nil {
		t.Error("h2 server without TLS was accepted")
	}
}
