package harness

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/frame"
	"github.com/evolutionnn/abp-agent-protocol/internal/tlsutil"
)

// runLocal starts a server for proto and runs cfg against it.
func runLocal(t *testing.T, cfg ClientConfig, useTLS bool) *Result {
	t.Helper()
	scfg := ServerConfig{Proto: cfg.Proto, Addr: "127.0.0.1:0", AdminAddr: "127.0.0.1:0", Codec: cfg.Codec}
	if useTLS {
		pair, err := tlsutil.SelfSigned()
		if err != nil {
			t.Fatal(err)
		}
		scfg.TLS, cfg.TLS = pair.Server, pair.Client
	}
	srv, err := StartServer(scfg)
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	cfg.Addr, cfg.AdminAddr = srv.Addr(), srv.AdminAddr()
	if cfg.Codec == 0 && cfg.Proto != ProtoABP {
		cfg.Codec = frame.CodecJSON
	}
	if cfg.Warmup == 0 {
		cfg.Warmup = 100 * time.Millisecond
	}
	if cfg.Duration == 0 {
		cfg.Duration = 400 * time.Millisecond
	}
	res, err := Run(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

func TestAllProtocolsAndWorkloads(t *testing.T) {
	type tc struct {
		proto Proto
		tls   bool
	}
	protos := []tc{{ProtoABP, false}, {ProtoABP, true}, {ProtoH1, false}, {ProtoH1, true}, {ProtoH2, true}, {ProtoH2C, false}}
	workloads := []ClientConfig{
		{Workload: Unary, Payload: 1024, PayloadKind: skills.Text, Concurrency: 20},
		{Workload: Unary, Payload: 20000, PayloadKind: skills.Binary, Concurrency: 8}, // ABP sends it as a body
		// A longer window: with 24 subtests in parallel under -race, one
		// 256 KiB transfer can take longer than the default 400 ms, and a
		// window with no finished task fails the run.
		{Workload: Bulk, Payload: 256 << 10, PayloadKind: skills.Binary, Concurrency: 4, Duration: 1500 * time.Millisecond},
		{Workload: Stream, Updates: 5, TokenDelay: time.Millisecond, Concurrency: 10},
	}
	for _, p := range protos {
		for _, w := range workloads {
			name := string(p.proto)
			if p.tls {
				name += "+tls"
			}
			name += "/" + string(w.Workload) + "/" + string(w.PayloadKind)
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				cfg := w
				cfg.Proto = p.proto
				res := runLocal(t, cfg, p.tls)
				m := res.Metrics
				if !res.OK {
					t.Fatalf("run failed: %v (errors %v)", res.Failures, m.ErrorSamples)
				}
				if m.Tasks == 0 || m.LatencyUS.Count != m.Tasks {
					t.Errorf("tasks %d, latency samples %d", m.Tasks, m.LatencyUS.Count)
				}
				if p.proto != ProtoH1 && m.TCPConns != 1 {
					t.Errorf("tcp_conns %d, want 1", m.TCPConns)
				}
				if p.proto == ProtoH1 && (m.TCPConns < 1 || m.TCPConns > 6) {
					t.Errorf("h1 tcp_conns %d, want 1..6", m.TCPConns)
				}
				// The wire carries the payload plus some overhead.
				if m.Wire.OverheadRatio < 1 {
					t.Errorf("overhead ratio %.3f < 1: payload %d, wire %+v", m.Wire.OverheadRatio, m.PayloadBytes, m.Wire)
				}
				if (w.Workload == Stream) != (m.TTFBUS != nil) {
					t.Errorf("ttfb present %v for %s", m.TTFBUS != nil, w.Workload)
				}
				if m.TTFBUS != nil && m.TTFBUS.P50 > m.LatencyUS.P50 {
					t.Errorf("ttfb p50 %.0f > latency p50 %.0f", m.TTFBUS.P50, m.LatencyUS.P50)
				}
				if m.Server == nil {
					t.Fatalf("no server stats: %v", res.Warnings)
				}
				// The server counts the same connection from the other end,
				// but only inside the window, which is part of the client's
				// span.
				if m.Server.BytesIn <= 0 || m.Server.BytesIn > m.Wire.BytesOut {
					t.Errorf("server read %d bytes, client wrote %d", m.Server.BytesIn, m.Wire.BytesOut)
				}
				if res.Params.TLS != p.tls || res.Settings["tls"] != p.tls {
					t.Errorf("tls recorded as %v / %v", res.Params.TLS, res.Settings["tls"])
				}
			})
		}
	}
}

// ABP's per-task overhead for a small unary echo is its two frames: the
// request head and the final update.
func TestABPWireBytesPerTask(t *testing.T) {
	res := runLocal(t, ClientConfig{Proto: ProtoABP, Codec: frame.CodecMsgPack, Workload: Unary, Payload: 64, Concurrency: 4}, false)
	if !res.OK {
		t.Fatal(res.Failures)
	}
	per := res.Metrics.Wire.BytesPerTask
	// 2 × 64 payload + 2 × 11 header + a few dozen bytes of MessagePack.
	if per < 150 || per > 250 {
		t.Errorf("ABP unary 64 B: %.1f bytes per task, want 150..250", per)
	}
}

func TestChecks(t *testing.T) {
	r := &Result{Params: Params{H1Pool: 6}, Metrics: Metrics{Tasks: 10, TCPConns: 7, LatencyUS: Summary{Count: 10}}}
	check(r, ClientConfig{Proto: ProtoH1})
	if r.OK || !strings.Contains(strings.Join(r.Failures, ";"), "pool of 6") {
		t.Errorf("h1 over its pool: ok %v, failures %v", r.OK, r.Failures)
	}
	if len(r.Warnings) != 1 {
		t.Errorf("want the low-samples warning, got %v", r.Warnings)
	}

	r = &Result{Metrics: Metrics{Tasks: 5000, TCPConns: 2, LatencyUS: Summary{Count: 5000}}}
	check(r, ClientConfig{Proto: ProtoH2})
	if r.OK {
		t.Error("h2 with 2 connections passed")
	}

	r = &Result{Metrics: Metrics{Tasks: 5000, Errors: 1, TCPConns: 1, LatencyUS: Summary{Count: 5000}}}
	check(r, ClientConfig{Proto: ProtoABP})
	if r.OK {
		t.Error("run with errors passed")
	}

	r = &Result{Metrics: Metrics{Tasks: 5000, TCPConns: 1, LatencyUS: Summary{Count: 5000}}}
	check(r, ClientConfig{Proto: ProtoABP})
	if !r.OK || len(r.Warnings) != 0 {
		t.Errorf("clean run: ok %v, failures %v, warnings %v", r.OK, r.Failures, r.Warnings)
	}
}

func TestBadConfig(t *testing.T) {
	ctx := context.Background()
	if _, err := Run(ctx, ClientConfig{Proto: ProtoH2C, Codec: frame.CodecMsgPack, Workload: Unary, Duration: time.Second}); err == nil {
		t.Error("HTTP with msgpack accepted")
	}
	if _, err := Run(ctx, ClientConfig{Proto: ProtoABP, Workload: Unary}); err == nil {
		t.Error("zero duration accepted")
	}
	if _, err := Run(ctx, ClientConfig{Proto: ProtoH2, Codec: frame.CodecJSON, Workload: Unary, Duration: time.Second, Addr: "127.0.0.1:1"}); err == nil {
		t.Error("h2 without TLS accepted")
	}
}

func TestResultFiles(t *testing.T) {
	res := runLocal(t, ClientConfig{Proto: ProtoABP, Codec: frame.CodecMsgPack, Workload: Stream, Updates: 3, Concurrency: 2,
		Tags: map[string]string{"rtt": "50"}}, false)
	out := filepath.Join(t.TempDir(), "exp.jsonl")
	for range 2 {
		if err := AppendJSONL(out, res); err != nil {
			t.Fatal(err)
		}
		if err := AppendJSONL(HistPath(out), res.Hists()); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(b)), "\n")
	if len(lines) != 2 {
		t.Fatalf("%d lines, want 2", len(lines))
	}
	var back map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &back); err != nil {
		t.Fatal(err)
	}
	if back["schema"] != SchemaVersion || back["tags"].(map[string]any)["rtt"] != "50" {
		t.Errorf("round trip: schema %v tags %v", back["schema"], back["tags"])
	}

	hb, err := os.ReadFile(HistPath(out))
	if err != nil {
		t.Fatal(err)
	}
	var hr HistRecord
	if err := json.Unmarshal([]byte(strings.SplitN(string(hb), "\n", 2)[0]), &hr); err != nil {
		t.Fatal(err)
	}
	if hr.RunID != res.RunID {
		t.Errorf("hist run_id %q, want %q", hr.RunID, res.RunID)
	}
	for name, s := range map[string]string{"latency": hr.Latency, "ttfb": hr.TTFB} {
		h, err := DecodeHist(s)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if h.TotalCount() != res.Metrics.Tasks {
			t.Errorf("%s histogram holds %d values, want %d", name, h.TotalCount(), res.Metrics.Tasks)
		}
	}
}

func TestMonoClock(t *testing.T) {
	a := mono()
	time.Sleep(5 * time.Millisecond)
	if d := mono() - a; d < 4*time.Millisecond || d > time.Second {
		t.Errorf("mono advanced %v over a 5 ms sleep", d)
	}
	// Resolution: two reads in a tight loop must differ by well under the
	// 0.5 ms step of Windows' time.Now.
	x := mono()
	var y time.Duration
	for y = mono(); y == x; y = mono() {
	}
	if y-x > 100*time.Microsecond {
		t.Errorf("clock step %v", y-x)
	}
}

// TestHolWorkload checks experiment 5's workload: probes go out on a timer
// whatever the load, the bulk streams keep running, and the ABP server's
// scheduler settings are recorded.
func TestHolWorkload(t *testing.T) {
	for _, p := range []Proto{ProtoABP, ProtoH1, ProtoH2C} {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			const rate, window = 100.0, 1500 * time.Millisecond
			res := runLocal(t, ClientConfig{
				Proto: p, Workload: Hol, Payload: 1024, ProbeRate: rate,
				BulkStreams: 2, BulkSize: 256 << 10, Duration: window,
			}, false)
			m := res.Metrics
			if !res.OK {
				t.Fatalf("run failed: %v (errors %v)", res.Failures, m.ErrorSamples)
			}
			// Probes due inside the window: rate × window, give or take one.
			want := rate * window.Seconds()
			if got := float64(m.Tasks); got < want-2 || got > want+2 {
				t.Errorf("%d probes measured, want about %.0f", m.Tasks, want)
			}
			if m.Background == nil || m.Background.Tasks == 0 || m.Background.PayloadMBPerS <= 0 {
				t.Fatalf("background load: %+v", m.Background)
			}
			if res.Params.ProbeRate != rate || res.Params.BulkStreams != 2 || res.Params.BulkSize != 256<<10 {
				t.Errorf("params: %+v", res.Params)
			}
			if p == ProtoABP {
				if res.Settings["server_priority"] != true || res.Settings["server_not_sent_lowat"] == nil {
					t.Errorf("server settings not recorded: %v", res.Settings)
				}
			}
		})
	}
}
