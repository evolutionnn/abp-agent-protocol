// Command abpbench measures ABP, HTTP/1.1 and HTTP/2 under the same
// workloads (IMPLEMENTATION_PLAN.md §4.6). It records throughput, latency
// percentiles, TTFB, bytes per task, TCP connection count and CPU use as one
// JSON line per run.
//
// Server and client in separate processes or containers:
//
//	abpbench server -proto h2c -addr :9000 -admin :9100
//	abpbench client -proto h2c -addr server:9000 -admin server:9100 \
//	    -workload unary -concurrency 100 -payload 1024 \
//	    -duration 30s -warmup 5s -out results/exp1.jsonl -tag rtt=0,loss=0
//
// Both in one process, for a quick local check (they share the CPU, so do
// not use it for reported numbers):
//
//	abpbench local -proto abp -workload stream -concurrency 10 -duration 5s
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/bench/harness"
	"github.com/evolutionnn/abp-agent-protocol/frame"
	"github.com/evolutionnn/abp-agent-protocol/internal/tlsutil"
)

const usage = `usage: abpbench <command> [flags]

commands:
  server   serve the skills over one protocol, with an admin endpoint
  client   run one benchmark against a server and record the result
  local    start a server in this process and run the client against it

run "abpbench <command> -h" for the flags of a command.
`

func main() {
	log.SetFlags(0)
	log.SetPrefix("abpbench: ")
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var err error
	ok := true
	switch os.Args[1] {
	case "server":
		err = runServer(ctx, os.Args[2:])
	case "client":
		ok, err = runClient(ctx, os.Args[2:], false)
	case "local":
		ok, err = runClient(ctx, os.Args[2:], true)
	case "-h", "-help", "--help", "help":
		fmt.Print(usage)
		return
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil {
		log.Fatal(err)
	}
	if !ok {
		os.Exit(1)
	}
}

func runServer(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("server", flag.ExitOnError)
	var (
		proto    = fs.String("proto", "abp", "protocol: abp, h1, h2 (TLS) or h2c")
		addr     = fs.String("addr", ":9000", "listen address")
		admin    = fs.String("admin", ":9100", "admin endpoint (GET /stats) address; empty to disable")
		useTLS   = fs.Bool("tls", false, "serve over TLS (h2 always does, h2c never)")
		certFile = fs.String("cert", "", "TLS certificate PEM (default: a new self-signed one)")
		keyFile  = fs.String("key", "", "TLS key PEM")
		certOut  = fs.String("cert-out", "", "write the self-signed certificate here for clients")
		certHost = fs.String("cert-hosts", "", "comma-separated names and IPs for the self-signed certificate (default: localhost, 127.0.0.1, ::1); add the name clients dial, e.g. server")
		codecArg = fs.String("codec", "msgpack", "codec ABP sends with: msgpack or json")
		noPrio   = fs.Bool("no-priority", false, "ABP: put every stream on one priority level (experiment 5, priority off)")
		lowat    = fs.Int("lowat", 0, "ABP: TCP_NOTSENT_LOWAT in bytes on Linux; 0 = default 32 KiB, -1 = off (experiment 5)")
	)
	fs.Parse(args)

	p, err := harness.ParseProto(*proto)
	if err != nil {
		return err
	}
	cd, err := parseCodec(*codecArg)
	if err != nil {
		return err
	}
	cfg := harness.ServerConfig{Proto: p, Addr: *addr, AdminAddr: *admin, Codec: cd, DisablePriority: *noPrio, NotSentLowat: *lowat}
	if p == harness.ProtoH2 {
		*useTLS = true
	}
	if *useTLS {
		pair, err := serverCert(*certFile, *keyFile, *certOut, *certHost)
		if err != nil {
			return err
		}
		cfg.TLS = pair.Server
	}
	srv, err := harness.StartServer(cfg)
	if err != nil {
		return err
	}
	defer srv.Close()
	log.Printf("serving %s on %s (tls %v), admin on %q", p, srv.Addr(), cfg.TLS != nil, srv.AdminAddr())
	select {
	case <-ctx.Done():
		return nil
	case err := <-srv.Err():
		return err
	}
}

func runClient(ctx context.Context, args []string, local bool) (bool, error) {
	name := "client"
	if local {
		name = "local"
	}
	fs := flag.NewFlagSet(name, flag.ExitOnError)
	var (
		proto       = fs.String("proto", "abp", "protocol: abp, h1, h2 (TLS) or h2c")
		addr        = fs.String("addr", "127.0.0.1:9000", "server address (client only)")
		admin       = fs.String("admin", "", "server admin address, for its CPU and byte counts (client only)")
		useTLS      = fs.Bool("tls", false, "use TLS (h2 always does, h2c never)")
		tlsCert     = fs.String("tls-cert", "", "trust this PEM certificate (from abpbench server -cert-out; client only)")
		codecArg    = fs.String("codec", "", "payload codec: msgpack or json (default: msgpack for abp, json for HTTP)")
		h1Pool      = fs.Int("h1-pool", 0, "HTTP/1.1 connection pool (0: 6, -1: unbounded)")
		workload    = fs.String("workload", "unary", "workload: unary (echo), bulk (blob), stream (generate) or hol (experiment 5: bulk background + fixed-rate probes)")
		concurrency = fs.Int("concurrency", 10, "closed-loop workers, each keeping one task outstanding")
		payload     = fs.Int("payload", 1024, "payload size in bytes (unary, bulk)")
		kind        = fs.String("payload-kind", "text", "payload kind: text or binary (unary, bulk)")
		updates     = fs.Int("updates", 50, "tokens per task (stream)")
		tokenDelay  = fs.Duration("token-delay", 20*time.Millisecond, "delay between tokens (stream)")
		probeRate   = fs.Float64("probe-rate", 50, "probes per second (hol); each probe is a -payload byte echo at priority 0")
		bulkStreams = fs.Int("bulk-streams", 2, "background streams fetching blobs back to back at priority 7 (hol)")
		bulkSize    = fs.Int("bulk-size", 1<<20, "size of each background blob in bytes (hol)")
		noPrio      = fs.Bool("no-priority", false, "local + abp only: run the server with priority off")
		lowat       = fs.Int("lowat", 0, "local + abp only: the server's TCP_NOTSENT_LOWAT (0 default, -1 off)")
		duration    = fs.Duration("duration", 30*time.Second, "measurement window")
		warmup      = fs.Duration("warmup", 5*time.Second, "warmup before the window, not measured")
		out         = fs.String("out", "", "append the result as one JSON line to this file (default: stdout); histograms go to <name>.hist.jsonl")
		tags        = fs.String("tag", "", "labels stored with the result, e.g. rtt=50,loss=1")
		commit      = fs.String("commit", os.Getenv("ABP_COMMIT"), "git commit to record (default: from the build, or $ABP_COMMIT)")
	)
	fs.Parse(args)

	cfg := harness.ClientConfig{
		Addr: *addr, AdminAddr: *admin, H1Pool: *h1Pool,
		Concurrency: *concurrency, Payload: *payload, PayloadKind: skills.Kind(*kind),
		Updates: *updates, TokenDelay: *tokenDelay,
		ProbeRate: *probeRate, BulkStreams: *bulkStreams, BulkSize: *bulkSize,
		Duration: *duration, Warmup: *warmup, Commit: *commit,
	}
	var err error
	if cfg.Proto, err = harness.ParseProto(*proto); err != nil {
		return false, err
	}
	if cfg.Workload, err = harness.ParseWorkload(*workload); err != nil {
		return false, err
	}
	if cfg.Tags, err = parseTags(*tags); err != nil {
		return false, err
	}
	switch {
	case *codecArg != "":
		if cfg.Codec, err = parseCodec(*codecArg); err != nil {
			return false, err
		}
	case cfg.Proto == harness.ProtoABP:
		cfg.Codec = frame.CodecMsgPack
	default:
		cfg.Codec = frame.CodecJSON
	}
	if cfg.Proto == harness.ProtoH2 {
		*useTLS = true
	}

	if local {
		scfg := harness.ServerConfig{Proto: cfg.Proto, Addr: "127.0.0.1:0", AdminAddr: "127.0.0.1:0", Codec: cfg.Codec,
			DisablePriority: *noPrio, NotSentLowat: *lowat}
		if *useTLS {
			pair, err := tlsutil.SelfSigned()
			if err != nil {
				return false, err
			}
			scfg.TLS, cfg.TLS = pair.Server, pair.Client
		}
		srv, err := harness.StartServer(scfg)
		if err != nil {
			return false, err
		}
		defer srv.Close()
		cfg.Addr, cfg.AdminAddr = srv.Addr(), srv.AdminAddr()
	} else if *useTLS {
		if *tlsCert == "" {
			return false, errors.New("TLS needs -tls-cert: the server's certificate (abpbench server -cert-out)")
		}
		pem, err := os.ReadFile(*tlsCert)
		if err != nil {
			return false, err
		}
		if cfg.TLS, err = tlsutil.ClientFromPEM(pem); err != nil {
			return false, err
		}
	}

	res, err := harness.Run(ctx, cfg)
	if err != nil {
		return false, err
	}
	if err := emit(res, *out); err != nil {
		return false, err
	}
	printSummary(res)
	return res.OK, nil
}

func emit(res *harness.Result, out string) error {
	if out == "" {
		b, err := json.Marshal(res)
		if err != nil {
			return err
		}
		fmt.Println(string(b))
		return nil
	}
	if err := harness.AppendJSONL(out, res); err != nil {
		return err
	}
	return harness.AppendJSONL(harness.HistPath(out), res.Hists())
}

// printSummary writes a one-line human summary to stderr.
func printSummary(r *harness.Result) {
	m := r.Metrics
	status := "ok"
	if !r.OK {
		status = "FAILED: " + strings.Join(r.Failures, "; ")
	}
	ttfb := ""
	if m.TTFBUS != nil {
		ttfb = fmt.Sprintf(" ttfb p50 %.2f ms p99 %.2f ms,", m.TTFBUS.P50/1e3, m.TTFBUS.P99/1e3)
	}
	log.Printf("%s %s c=%d: %d tasks, %.0f tasks/s, %.2f MB/s, p50 %.2f ms p99 %.2f ms,%s %.0f B/task (x%.2f), %d conns [%s]",
		r.Params.Proto, r.Params.Workload, r.Params.Concurrency, m.Tasks, m.TasksPerS, m.PayloadMBPerS,
		m.LatencyUS.P50/1e3, m.LatencyUS.P99/1e3, ttfb, m.Wire.BytesPerTask, m.Wire.OverheadRatio, m.TCPConns, status)
	if b := m.Background; b != nil {
		log.Printf("  background: %d bulk tasks, %.2f MB/s; the tasks above are the probes", b.Tasks, b.PayloadMBPerS)
	}
	for _, w := range r.Warnings {
		log.Printf("warning: %s", w)
	}
}

func parseTags(s string) (map[string]string, error) {
	m := map[string]string{}
	if s == "" {
		return m, nil
	}
	for _, kv := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("bad tag %q: want key=value", kv)
		}
		m[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	return m, nil
}

func parseCodec(s string) (frame.Codec, error) {
	switch s {
	case "msgpack":
		return frame.CodecMsgPack, nil
	case "json":
		return frame.CodecJSON, nil
	}
	return 0, fmt.Errorf("unknown codec %q (want msgpack or json)", s)
}

func serverCert(certFile, keyFile, certOut, hosts string) (*tlsutil.Pair, error) {
	if certFile != "" || keyFile != "" {
		c, err := os.ReadFile(certFile)
		if err != nil {
			return nil, err
		}
		k, err := os.ReadFile(keyFile)
		if err != nil {
			return nil, err
		}
		return tlsutil.FromPEM(c, k)
	}
	var hs []string
	for _, h := range strings.Split(hosts, ",") {
		if h = strings.TrimSpace(h); h != "" {
			hs = append(hs, h)
		}
	}
	pair, err := tlsutil.SelfSigned(hs...)
	if err != nil {
		return nil, err
	}
	if certOut != "" {
		if err := os.WriteFile(certOut, pair.CertPEM, 0o644); err != nil {
			return nil, err
		}
	}
	return pair, nil
}
