// Command agent-b is the ABP server agent: it serves the built-in skills
// (echo, blob, generate, progress) over ABP.
//
//	agent-b -addr :7000
//	agent-b -addr :7443 -tls -cert-out cert.pem   # TLS with a self-signed certificate
//	agent-b -addr :7000 -llm qwen2.5:1.5b         # also serve chat from a real model (Ollama)
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/abpskills"
	"github.com/evolutionnn/abp-agent-protocol/agents/demolog"
	"github.com/evolutionnn/abp-agent-protocol/agents/llm"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/frame"
	"github.com/evolutionnn/abp-agent-protocol/internal/tlsutil"
)

// logf logs to the terminal and, with -log-dir, to the trace file.
var logf = log.Printf

func main() {
	var (
		addr      = flag.String("addr", ":7000", "listen address")
		codecName = flag.String("codec", "msgpack", "codec this side sends with: msgpack or json")
		bench     = flag.Bool("bench", true, "use the benchmark settings (1 MiB / 3 MiB windows, 1024 streams) instead of the spec defaults")
		useTLS    = flag.Bool("tls", false, "serve over TLS with a self-signed certificate")
		certOut   = flag.String("cert-out", "", "with -tls: write the certificate here for clients to trust")
		noPrio    = flag.Bool("no-priority", false, "put every stream on one priority level (experiment 5: priority off)")
		lowat     = flag.Int("lowat", 0, "TCP_NOTSENT_LOWAT in bytes on Linux; 0 = default 32 KiB, -1 = off (experiment 5)")
		llmModel  = flag.String("llm", "", "serve the chat skill with this Ollama model, e.g. qwen2.5:1.5b (live demo only)")
		ollamaURL = flag.String("ollama", llm.URLFromEnv(), "Ollama base URL")
		persona   = flag.String("persona", llm.TeacherPersona, "with -llm: the model's system prompt")
		lang      = flag.String("lang", "en", "with -llm: reply language, en or tr")
		maxTok    = flag.Int("llm-max-tokens", 160, "with -llm: longest reply in tokens")
		logDir    = flag.String("log-dir", "logs", "append every ABP frame and event to <dir>/"+demolog.TraceFile+"; empty = off")
	)
	flag.Parse()

	trace, err := demolog.Open(*logDir, demolog.TraceFile, "agent-b")
	if err != nil {
		log.Fatal(err)
	}
	defer trace.Close()
	trace.Start("server started")
	logf = func(format string, args ...any) {
		log.Printf(format, args...)
		trace.Event(format, args...)
	}

	cd, err := parseCodec(*codecName)
	if err != nil {
		log.Fatal(err)
	}
	cfg := abp.Config{AgentID: "agent-b", Codec: cd}
	if *bench {
		cfg = abp.BenchConfig("agent-b", cd)
	}
	cfg.DisablePriority = *noPrio
	cfg.NotSentLowat = *lowat
	if trace != nil {
		cfg.Trace = trace.Trace
	}
	srv := abp.NewServer(cfg)
	abpskills.Register(srv, skills.Default())
	srv.HandleSkill("build", "accepts a build job and pushes a notice when its artifact is ready", build)
	if *llmModel != "" {
		lc := &llm.Client{URL: *ollamaURL, Model: *llmModel, MaxTokens: *maxTok}
		logf("agent-b: loading %s", *llmModel)
		if err := lc.Warm(context.Background()); err != nil {
			log.Fatal(err)
		}
		llm.Serve(srv, lc, llm.WithLang(*persona, *lang), logf)
		logf("agent-b: chat skill on %s via %s", *llmModel, *ollamaURL)
	}

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	if *useTLS {
		pair, err := tlsutil.SelfSigned()
		if err != nil {
			log.Fatal(err)
		}
		if *certOut != "" {
			if err := os.WriteFile(*certOut, pair.CertPEM, 0o644); err != nil {
				log.Fatal(err)
			}
		}
		ln = tls.NewListener(ln, pair.Server)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	go func() { <-ctx.Done(); srv.Close() }()

	logf("agent-b: ABP on %s (codec %s, tls %v, max_streams %d, priority %v, lowat %d)",
		ln.Addr(), cd, *useTLS, cfg.MaxStreams, !*noPrio, *lowat)
	if trace != nil {
		logf("agent-b: logging ABP frames to %s", trace.Path())
	}
	if err := srv.Serve(ln); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

// build answers at once that the job was accepted, then, 300 ms later,
// opens a push stream that agent A never asked for: "artifact for task N
// is ready" (demo step 3, §3.6).
func build(ctx context.Context, req *abp.Request, w *abp.UpdateWriter) error {
	if err := w.Update(ctx, abp.Update{Seq: 1, Data: []byte("build accepted"), Final: true}); err != nil {
		return err
	}
	go func() {
		time.Sleep(300 * time.Millisecond)
		msg := fmt.Sprintf("artifact for task %d is ready (%d bytes)", req.StreamID, 4096)
		_, err := req.Conn.Push(req.Conn.Context(), abp.Update{
			Seq: 1, Progress: 100, Data: []byte(msg), RelatedStream: req.StreamID, Final: true,
		}, abp.WithPriority(1))
		if err != nil {
			logf("push for task %d: %v", req.StreamID, err)
		}
	}()
	return nil
}

func parseCodec(s string) (frame.Codec, error) {
	switch s {
	case "msgpack":
		return frame.CodecMsgPack, nil
	case "json":
		return frame.CodecJSON, nil
	}
	return 0, &frame.Error{Code: frame.ErrUnsupportedCodec, Msg: s}
}
