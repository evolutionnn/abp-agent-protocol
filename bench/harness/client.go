// Package harness is the benchmark harness behind the abpbench command: a
// server that serves the built-in skills over ABP, h1, h2 or h2c, and a
// client that drives one workload against it for a fixed time and reports
// throughput, latency, bytes per task and connection counts as one JSON
// line (IMPLEMENTATION_PLAN.md §4.6).
package harness

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/abpskills"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpclient"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpconf"
	"github.com/evolutionnn/abp-agent-protocol/frame"
	"github.com/evolutionnn/abp-agent-protocol/internal/countconn"
)

// Proto is the protocol under test.
type Proto string

const (
	ProtoABP Proto = "abp"
	ProtoH1  Proto = "h1"
	ProtoH2  Proto = "h2"
	ProtoH2C Proto = "h2c"
)

// ParseProto converts a flag value to a Proto.
func ParseProto(s string) (Proto, error) {
	switch p := Proto(strings.ToLower(s)); p {
	case ProtoABP, ProtoH1, ProtoH2, ProtoH2C:
		return p, nil
	}
	return "", fmt.Errorf("unknown protocol %q (want abp, h1, h2 or h2c)", s)
}

// Workload is what each task does.
type Workload string

const (
	// Unary sends Payload bytes to echo and gets the same bytes back.
	Unary Workload = "unary"
	// Bulk asks blob for Payload bytes: a small request, a large response.
	Bulk Workload = "bulk"
	// Stream asks generate for Updates tokens, the first at once and then
	// one every TokenDelay. It records TTFB as well as latency.
	Stream Workload = "stream"
	// Hol is experiment 5 (head-of-line blocking and priority, §4.7):
	// BulkStreams workers fetch BulkSize blobs back to back at priority 7
	// for the whole run, while urgent Payload-byte echo probes go out at
	// priority 0 on a timer, ProbeRate per second, whatever the load. The
	// probes are the measured tasks; their latency counts from the time
	// each probe was due, so a stalled probe cannot hide the ones behind
	// it. The bulk transfer is reported as Metrics.Background.
	Hol Workload = "hol"
)

// ParseWorkload converts a flag value to a Workload.
func ParseWorkload(s string) (Workload, error) {
	switch w := Workload(strings.ToLower(s)); w {
	case Unary, Bulk, Stream, Hol:
		return w, nil
	}
	return "", fmt.Errorf("unknown workload %q (want unary, bulk, stream or hol)", s)
}

// Priorities the hol workload uses (ABP only; HTTP has no priority signal).
const (
	probePriority = 0
	bulkPriority  = 7
)

// ClientConfig configures one benchmark run.
type ClientConfig struct {
	Proto Proto
	// Addr is the server's address.
	Addr string
	// AdminAddr is the server's admin endpoint, for its CPU and byte
	// counts. Optional.
	AdminAddr string
	// TLS, if set, is the client TLS config. Required for h2, forbidden
	// for h2c.
	TLS *tls.Config
	// Codec is the codec ABP sends with. HTTP always uses JSON; asking it
	// for MessagePack is an error until the codec-ablation endpoints exist.
	Codec frame.Codec
	// H1Pool is the HTTP/1.1 connection limit: 0 means 6, negative means
	// unbounded.
	H1Pool int

	Workload    Workload
	Concurrency int
	// Payload is the payload size in bytes (unary, bulk).
	Payload int
	// PayloadKind is text or binary (unary, bulk).
	PayloadKind skills.Kind
	// Updates and TokenDelay shape the stream workload.
	Updates    int
	TokenDelay time.Duration
	// ProbeRate (probes per second), BulkStreams and BulkSize shape the hol
	// workload. Defaults: 50, 2 and 1 MiB (§4.7, Exp 5).
	ProbeRate   float64
	BulkStreams int
	BulkSize    int

	// Warmup runs before the measurement window and is not measured.
	Warmup time.Duration
	// Duration is the measurement window.
	Duration time.Duration
	// Grace bounds how long the run waits for tasks still in flight when
	// the window closes. Default 30 s.
	Grace time.Duration

	// Tags are free-form labels stored with the result, for example the
	// netem settings: rtt=50,loss=1.
	Tags map[string]string
	// Commit overrides the git commit recorded in Env.
	Commit string
}

func (c *ClientConfig) setDefaults() error {
	if c.Concurrency <= 0 {
		c.Concurrency = 1
	}
	if c.PayloadKind == "" {
		c.PayloadKind = skills.Text
	}
	if !c.PayloadKind.Valid() {
		return fmt.Errorf("unknown payload kind %q", c.PayloadKind)
	}
	if c.Payload < 0 {
		return errors.New("negative payload")
	}
	if c.Workload == Stream && c.Updates <= 0 {
		c.Updates = skills.DefaultTokens
	}
	if c.Workload == Hol {
		if c.ProbeRate <= 0 {
			c.ProbeRate = 50
		}
		if c.BulkStreams <= 0 {
			c.BulkStreams = 2
		}
		if c.BulkSize <= 0 {
			c.BulkSize = 1 << 20
		}
		c.Concurrency = c.BulkStreams
	}
	if c.Duration <= 0 {
		return errors.New("duration must be positive")
	}
	if c.Grace <= 0 {
		c.Grace = 30 * time.Second
	}
	if c.Proto != ProtoABP && c.Codec != frame.CodecJSON {
		return fmt.Errorf("%s supports only the json codec for now", c.Proto)
	}
	return nil
}

// transport runs one task: it calls skill and passes each update to fn.
// prio is the task's priority; only ABP sends it.
type transport interface {
	run(ctx context.Context, skill string, p skills.Params, prio uint8, fn func(skills.Update) error) error
	dials() int64
	settings() map[string]any
	close()
}

// Run connects, warms up, measures one window and returns the result. An
// error means the run could not be carried out at all; a run that ran but
// failed a check returns a Result with OK false.
func Run(ctx context.Context, cfg ClientConfig) (*Result, error) {
	if err := cfg.setDefaults(); err != nil {
		return nil, err
	}
	res := &Result{
		Schema: SchemaVersion,
		Time:   time.Now().UTC(),
		Params: Params{
			Proto: string(cfg.Proto), Workload: string(cfg.Workload),
			Concurrency: cfg.Concurrency, Payload: cfg.Payload, PayloadKind: string(cfg.PayloadKind),
			DurationS: cfg.Duration.Seconds(), WarmupS: cfg.Warmup.Seconds(),
			TLS: cfg.TLS != nil, Codec: cfg.Codec.String(), Addr: cfg.Addr,
		},
		Tags:     cfg.Tags,
		Failures: []string{},
		Warnings: []string{},
		Env:      CurrentEnv(cfg.Commit),
	}
	res.RunID = newRunID(res.Time)
	if res.Tags == nil {
		res.Tags = map[string]string{}
	}
	if cfg.Workload == Stream {
		// The stream workload's payload is the generated tokens.
		res.Params.Payload, res.Params.PayloadKind = 0, ""
		res.Params.Updates = cfg.Updates
		res.Params.TokenDelayMS = int(cfg.TokenDelay / time.Millisecond)
	}
	if cfg.Workload == Hol {
		res.Params.ProbeRate = cfg.ProbeRate
		res.Params.BulkStreams = cfg.BulkStreams
		res.Params.BulkSize = cfg.BulkSize
	}
	if cfg.Proto == ProtoH1 {
		res.Params.H1Pool = cfg.H1Pool
		if res.Params.H1Pool == 0 {
			res.Params.H1Pool = httpconf.DefaultH1Pool
		}
	}

	var counter countconn.Counter
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Cold start: connection setup plus one small task.
	t0 := mono()
	tr, err := newTransport(ctx, cfg, &counter)
	if err != nil {
		return nil, err
	}
	defer tr.close()
	if err := tr.run(ctx, "echo", skills.Params{Data: []byte("warmup")}, frame.DefaultPriority, func(skills.Update) error { return nil }); err != nil {
		return nil, fmt.Errorf("first call: %w", err)
	}
	res.Metrics.ConnectUS = float64((mono() - t0).Nanoseconds()) / 1e3
	res.Settings = tr.settings()

	mainTask := newTask(cfg)
	// Wire bytes are counted from here until every worker has stopped, and
	// divided by every task that finished in that span. Counting them only
	// inside the window would blur the ratio with the tasks in flight at
	// its edges, which matters for large payloads.
	wire0 := counter.Snapshot()
	start := mono()
	ws, we := start+cfg.Warmup, start+cfg.Warmup+cfg.Duration

	// Snapshots at both ends of the window.
	type snap struct {
		user, sys time.Duration
		cpuOK     bool
		server    ServerStats
		serverErr error
	}
	take := func() snap {
		var s snap
		s.user, s.sys, s.cpuOK = processCPU()
		if cfg.AdminAddr != "" {
			s.server, s.serverErr = fetchStats(ctx, cfg.AdminAddr)
		}
		return s
	}
	var s0, s1 snap
	snapDone := make(chan struct{})
	go func() {
		defer close(snapDone)
		if !sleepUntil(ctx, ws) {
			return
		}
		s0 = take()
		if !sleepUntil(ctx, we) {
			return
		}
		s1 = take()
	}()

	// workers produce the measured tasks; background workers (hol) only
	// produce load, reported separately.
	var workers, background []*workerStats
	var wg sync.WaitGroup
	closedLoop := func(t task, n int) []*workerStats {
		out := make([]*workerStats, n)
		for i := range out {
			w := &workerStats{lat: newHist()}
			if cfg.Workload == Stream {
				w.ttfb = newHist()
			}
			out[i] = w
			wg.Add(1)
			go func() {
				defer wg.Done()
				w.loop(ctx, tr, t, ws, we)
			}()
		}
		return out
	}
	if cfg.Workload == Hol {
		background = closedLoop(bulkTask(cfg), cfg.BulkStreams)
		probe := &workerStats{lat: newHist()}
		workers = []*workerStats{probe}
		wg.Add(1)
		go func() {
			defer wg.Done()
			probe.probeLoop(ctx, tr, mainTask, cfg.ProbeRate, start, ws, we)
		}()
	} else {
		workers = closedLoop(mainTask, cfg.Concurrency)
	}

	// Wait for the window to close, then give in-flight tasks a grace
	// period before cancelling them.
	allDone := make(chan struct{})
	go func() { wg.Wait(); close(allDone) }()
	<-snapDone
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	select {
	case <-allDone:
	case <-time.After(cfg.Grace):
		res.Warnings = append(res.Warnings, fmt.Sprintf("tasks still running %v after the window closed were cancelled", cfg.Grace))
		cancel()
		<-allDone
	}
	wire := counter.Snapshot().Sub(wire0)

	// Merge the workers' results.
	lat := newHist()
	var ttfb *hdrhistogram.Histogram
	if cfg.Workload == Stream {
		ttfb = newHist()
	}
	m := &res.Metrics
	var allTasks, allPayload int64
	if len(background) > 0 {
		bg := &Background{}
		for _, w := range background {
			allTasks += w.allTasks
			allPayload += w.allPayload
			bg.Tasks += w.tasks
			bg.Errors += w.errors
			bg.PayloadBytes += w.payload
		}
		bg.PayloadMBPerS = float64(bg.PayloadBytes) / 1e6 / (we - ws).Seconds()
		m.Background = bg
		if bg.Errors > 0 {
			res.Failures = append(res.Failures, fmt.Sprintf("%d background tasks failed", bg.Errors))
		}
	}
	for _, w := range workers {
		allTasks += w.allTasks
		allPayload += w.allPayload
		lat.Merge(w.lat)
		if ttfb != nil {
			ttfb.Merge(w.ttfb)
		}
		m.Tasks += w.tasks
		m.Errors += w.errors
		m.PayloadBytes += w.payload
		for _, e := range w.errSamples {
			if len(m.ErrorSamples) < 5 {
				m.ErrorSamples = append(m.ErrorSamples, e)
			}
		}
	}
	m.WindowS = (we - ws).Seconds()
	m.TasksPerS = float64(m.Tasks) / m.WindowS
	m.PayloadMBPerS = float64(m.PayloadBytes) / 1e6 / m.WindowS
	m.LatencyUS = summarize(lat)
	if ttfb != nil {
		s := summarize(ttfb)
		m.TTFBUS = &s
	}
	res.latHist, res.ttfbHist = lat, ttfb

	m.Wire = Wire{BytesOut: wire.BytesOut, BytesIn: wire.BytesIn, Tasks: allTasks, PayloadBytes: allPayload}
	total := float64(wire.BytesIn + wire.BytesOut)
	if allTasks > 0 {
		m.Wire.BytesPerTask = total / float64(allTasks)
	}
	if allPayload > 0 {
		m.Wire.OverheadRatio = total / float64(allPayload)
	}
	m.TCPConns = tr.dials()
	if s0.cpuOK && s1.cpuOK {
		m.ClientCPU = cpuWindow(s1.user-s0.user, s1.sys-s0.sys, m.Tasks)
	}
	if cfg.AdminAddr != "" {
		switch {
		case s0.serverErr != nil:
			res.Warnings = append(res.Warnings, "server stats: "+s0.serverErr.Error())
		case s1.serverErr != nil:
			res.Warnings = append(res.Warnings, "server stats: "+s1.serverErr.Error())
		default:
			if s1.server.ABP != nil {
				res.Settings["server_priority"] = s1.server.ABP.Priority
				res.Settings["server_not_sent_lowat"] = s1.server.ABP.NotSentLowat
			}
			d := s1.server.Snapshot.Sub(s0.server.Snapshot)
			sw := &ServerWindow{BytesIn: d.BytesIn, BytesOut: d.BytesOut, Conns: d.Conns, Goroutines: s1.server.Goroutines}
			if s0.server.CPUOK && s1.server.CPUOK {
				sw.CPU = cpuWindow(
					time.Duration((s1.server.CPUUserS-s0.server.CPUUserS)*1e9),
					time.Duration((s1.server.CPUSysS-s0.server.CPUSysS)*1e9), m.Tasks)
			}
			m.Server = sw
		}
	}

	check(res, cfg)
	return res, nil
}

// check fills in Failures, Warnings and OK.
func check(res *Result, cfg ClientConfig) {
	m := &res.Metrics
	if m.Tasks == 0 {
		res.Failures = append(res.Failures, "no task completed inside the measurement window")
	}
	if m.Errors > 0 {
		res.Failures = append(res.Failures, fmt.Sprintf("%d tasks failed", m.Errors))
	}
	// One connection for the multiplexed protocols; at most the pool for
	// h1 (§4.5).
	switch cfg.Proto {
	case ProtoABP, ProtoH2, ProtoH2C:
		if m.TCPConns != 1 {
			res.Failures = append(res.Failures, fmt.Sprintf("%s used %d TCP connections, want 1", cfg.Proto, m.TCPConns))
		}
	case ProtoH1:
		if pool := int64(res.Params.H1Pool); pool > 0 && m.TCPConns > pool {
			res.Failures = append(res.Failures, fmt.Sprintf("h1 used %d TCP connections, more than its pool of %d", m.TCPConns, pool))
		}
	}
	if m.LatencyUS.Count < MinSamplesP99 {
		res.Warnings = append(res.Warnings, fmt.Sprintf("only %d latency samples; p99 needs at least %d", m.LatencyUS.Count, MinSamplesP99))
	}
	res.OK = len(res.Failures) == 0
}

func cpuWindow(user, sys time.Duration, tasks int64) *CPU {
	c := &CPU{UserS: user.Seconds(), SysS: sys.Seconds()}
	if tasks > 0 {
		c.USPerTask = (c.UserS + c.SysS) * 1e6 / float64(tasks)
	}
	return c
}

// sleepUntil sleeps until mono() reaches t. Timers may fire a little
// early on coarse clocks, so it re-checks.
func sleepUntil(ctx context.Context, t time.Duration) bool {
	for {
		d := t - mono()
		if d <= 0 {
			return true
		}
		if !sleepFor(ctx, d) {
			return false
		}
	}
}

func sleepFor(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// task is one workload's request and the check of its response.
type task struct {
	skill string
	p     skills.Params
	prio  uint8
	// reqBytes is the payload the request carries.
	reqBytes int64
	// verify checks the response: total data bytes and number of updates.
	verify func(dataBytes int64, updates int) error
}

func newTask(cfg ClientConfig) task {
	switch cfg.Workload {
	case Bulk:
		want := int64(cfg.Payload)
		return task{
			skill: "blob",
			prio:  frame.DefaultPriority,
			p:     skills.Params{Size: cfg.Payload, Kind: cfg.PayloadKind},
			verify: func(n int64, _ int) error {
				if n != want {
					return fmt.Errorf("blob returned %d bytes, want %d", n, want)
				}
				return nil
			},
		}
	case Stream:
		want := cfg.Updates
		return task{
			skill: "generate",
			prio:  frame.DefaultPriority,
			p:     skills.Params{Tokens: cfg.Updates, TokenDelayMS: int(cfg.TokenDelay / time.Millisecond)},
			verify: func(_ int64, u int) error {
				if u != want {
					return fmt.Errorf("generate sent %d updates, want %d", u, want)
				}
				return nil
			},
		}
	default: // Unary, and the hol workload's probes
		data := skills.MakePayload(cfg.Payload, cfg.PayloadKind, 1)
		want := int64(len(data))
		prio := frame.DefaultPriority
		if cfg.Workload == Hol {
			prio = probePriority
		}
		return task{
			skill:    "echo",
			p:        skills.Params{Data: data, DataKind: cfg.PayloadKind},
			prio:     prio,
			reqBytes: want,
			verify: func(n int64, _ int) error {
				if n != want {
					return fmt.Errorf("echo returned %d bytes, want %d", n, want)
				}
				return nil
			},
		}
	}
}

// bulkTask is the hol workload's background load: BulkSize binary bytes
// from blob at the lowest priority.
func bulkTask(cfg ClientConfig) task {
	want := int64(cfg.BulkSize)
	return task{
		skill: "blob",
		prio:  bulkPriority,
		p:     skills.Params{Size: cfg.BulkSize, Kind: skills.Binary},
		verify: func(n int64, _ int) error {
			if n != want {
				return fmt.Errorf("blob returned %d bytes, want %d", n, want)
			}
			return nil
		},
	}
}

// probeLoop sends one probe every 1/rate seconds from start until the
// window closes, each in its own goroutine, so a slow probe never delays
// the next (open loop). A probe is measured if it was due inside the
// window, and its latency counts from when it was due, not from when it
// actually left, which avoids coordinated omission (§4.6).
func (w *workerStats) probeLoop(ctx context.Context, tr transport, t task, rate float64, start, ws, we time.Duration) {
	interval := time.Duration(float64(time.Second) / rate)
	var mu sync.Mutex
	var pwg sync.WaitGroup
	defer pwg.Wait()
	for i := 0; ; i++ {
		due := start + time.Duration(i)*interval
		if due >= we || !sleepUntil(ctx, due) {
			return
		}
		pwg.Add(1)
		go func() {
			defer pwg.Done()
			var data int64
			var updates int
			err := tr.run(ctx, t.skill, t.p, t.prio, func(u skills.Update) error {
				updates++
				data += int64(len(u.Data))
				return nil
			})
			end := mono()
			if err == nil {
				err = t.verify(data, updates)
			}
			mu.Lock()
			defer mu.Unlock()
			w.record(ctx, t, err, data, due, end, due >= ws && due < we, 0)
		}()
	}
}

// workerStats is one worker's share of the results. A closed-loop worker
// owns its histograms, so recording needs no lock; the probe loop locks.
type workerStats struct {
	lat, ttfb  *hdrhistogram.Histogram
	tasks      int64 // finished inside the window
	allTasks   int64 // finished at any time, for the wire metrics
	allPayload int64
	errors     int64
	payload    int64
	errSamples []string
}

// loop keeps one task outstanding until the window closes. Tasks that
// finish inside [ws, we] are measured; the others only generate load.
func (w *workerStats) loop(ctx context.Context, tr transport, t task, ws, we time.Duration) {
	for ctx.Err() == nil {
		start := mono()
		if start >= we {
			return
		}
		var first time.Duration
		var data int64
		var updates int
		err := tr.run(ctx, t.skill, t.p, t.prio, func(u skills.Update) error {
			if updates == 0 {
				first = mono()
			}
			updates++
			data += int64(len(u.Data))
			return nil
		})
		end := mono()
		if err == nil {
			err = t.verify(data, updates)
		}
		if !w.record(ctx, t, err, data, start, end, end >= ws && end <= we, first) {
			return
		}
	}
}

// record accounts for one finished task. measured says whether it counts
// toward the window's metrics. It returns false if the run is being
// cancelled.
func (w *workerStats) record(ctx context.Context, t task, err error, data int64, start, end time.Duration, measured bool, first time.Duration) bool {
	if err == nil {
		w.allTasks++
		w.allPayload += t.reqBytes + data
	}
	if !measured {
		return true
	}
	if err != nil {
		if ctx.Err() != nil {
			return false
		}
		w.errors++
		if len(w.errSamples) < 5 {
			w.errSamples = append(w.errSamples, err.Error())
		}
		return true
	}
	w.tasks++
	w.payload += t.reqBytes + data
	recordUS(w.lat, end-start)
	if w.ttfb != nil {
		recordUS(w.ttfb, first-start)
	}
	return true
}

func newTransport(ctx context.Context, cfg ClientConfig, counter *countconn.Counter) (transport, error) {
	if cfg.Proto == ProtoABP {
		return dialABP(ctx, cfg, counter)
	}
	if cfg.Proto == ProtoH2 && cfg.TLS == nil {
		return nil, errors.New("h2 needs TLS: pass a certificate to trust")
	}
	c, err := httpclient.New(httpclient.Config{
		Proto:  httpconf.Proto(cfg.Proto),
		Addr:   cfg.Addr,
		TLS:    cfg.TLS,
		H1Pool: cfg.H1Pool,
		Dial:   httpclient.DialFunc(countconn.Dialer(counter, nil)),
	})
	if err != nil {
		return nil, err
	}
	return &httpTransport{c: c}, nil
}

type httpTransport struct{ c *httpclient.Client }

func (h *httpTransport) run(ctx context.Context, skill string, p skills.Params, _ uint8, fn func(skills.Update) error) error {
	if skill == "generate" {
		return h.c.Stream(ctx, skill, p, fn)
	}
	u, err := h.c.Call(ctx, skill, p)
	if err != nil {
		return err
	}
	return fn(u)
}
func (h *httpTransport) dials() int64             { return h.c.Dials() }
func (h *httpTransport) settings() map[string]any { return h.c.Settings() }
func (h *httpTransport) close()                   { h.c.Close() }

type abpTransport struct {
	conn  *abp.Conn
	cfg   abp.Config
	tls   bool
	ndial int64
}

// dialABP dials like abp.Dial, but through the byte counter, which must sit
// beneath TLS.
func dialABP(ctx context.Context, cfg ClientConfig, counter *countconn.Counter) (*abpTransport, error) {
	nc, err := countconn.Dialer(counter, nil)(ctx, "tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	if cfg.TLS != nil {
		tcfg := cfg.TLS
		if tcfg.ServerName == "" && !tcfg.InsecureSkipVerify {
			host, _, _ := net.SplitHostPort(cfg.Addr)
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
	acfg := abp.BenchConfig("abpbench-client", cfg.Codec)
	conn, err := abp.NewClientConn(nc, acfg)
	if err != nil {
		nc.Close()
		return nil, err
	}
	return &abpTransport{conn: conn, cfg: acfg, tls: cfg.TLS != nil, ndial: 1}, nil
}

func (a *abpTransport) run(ctx context.Context, skill string, p skills.Params, prio uint8, fn func(skills.Update) error) error {
	return abpskills.Stream(ctx, a.conn, skill, p, fn, abp.WithPriority(prio))
}
func (a *abpTransport) dials() int64 { return a.ndial }
func (a *abpTransport) settings() map[string]any {
	m := map[string]any{
		"proto":          "abp",
		"max_frame_size": a.cfg.MaxFrameSize,
		"stream_window":  a.cfg.StreamWindow,
		"conn_window":    a.cfg.ConnWindow,
		"max_streams":    a.cfg.MaxStreams,
		"codec":          a.cfg.Codec.String(),
		"tls":            a.tls,
		"inline_max":     frame.InlineMax,
		"scheduler":      "priority",
		"flow_control":   true,
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if h, err := a.conn.PeerHello(ctx); err == nil {
		m["peer_agent_id"] = h.AgentID
		m["peer_max_streams"] = h.MaxStreams
		m["peer_max_frame_size"] = h.MaxFrameSize
		m["peer_codec"] = h.Codec.String()
	}
	return m
}
func (a *abpTransport) close() { a.conn.Close() }
