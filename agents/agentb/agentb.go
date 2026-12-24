// Package agentb is the ABP server agent: it serves the built-in skills
// (echo, blob, generate, progress, build) and, with a model, the chat skill.
// The agent-b command runs it from the command line; demo-web starts it as a
// separate process for each session.
package agentb

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"net"
	"os"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/abpskills"
	"github.com/evolutionnn/abp-agent-protocol/agents/llm"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/frame"
	"github.com/evolutionnn/abp-agent-protocol/internal/tlsutil"
)

// Options configure agent B. Flags registers them as command-line flags.
type Options struct {
	Addr       string
	Codec      string
	Bench      bool
	TLS        bool
	CertOut    string
	NoPriority bool
	Lowat      int
	LLM        string // Ollama model for the chat skill; "" = no chat skill
	Ollama     string
	Persona    string
	Lang       string
	MaxTokens  int
}

// Flags registers the options on fs and returns them, filled in once fs is
// parsed.
func Flags(fs *flag.FlagSet) *Options {
	o := &Options{}
	fs.StringVar(&o.Addr, "addr", ":7000", "listen address")
	fs.StringVar(&o.Codec, "codec", "msgpack", "codec this side sends with: msgpack or json")
	fs.BoolVar(&o.Bench, "bench", true, "use the benchmark settings (1 MiB / 3 MiB windows, 1024 streams) instead of the spec defaults")
	fs.BoolVar(&o.TLS, "tls", false, "serve over TLS with a self-signed certificate")
	fs.StringVar(&o.CertOut, "cert-out", "", "with -tls: write the certificate here for clients to trust")
	fs.BoolVar(&o.NoPriority, "no-priority", false, "put every stream on one priority level (experiment 5: priority off)")
	fs.IntVar(&o.Lowat, "lowat", 0, "TCP_NOTSENT_LOWAT in bytes on Linux; 0 = default 32 KiB, -1 = off (experiment 5)")
	fs.StringVar(&o.LLM, "llm", "", "serve the chat skill with this Ollama model, e.g. qwen2.5:1.5b (live demo only)")
	fs.StringVar(&o.Ollama, "ollama", llm.URLFromEnv(), "Ollama base URL")
	fs.StringVar(&o.Persona, "persona", llm.TeacherPersona, "with -llm: the model's system prompt")
	fs.StringVar(&o.Lang, "lang", "en", "with -llm: reply language, en or tr")
	fs.IntVar(&o.MaxTokens, "llm-max-tokens", 160, "with -llm: longest reply in tokens")
	return o
}

// Hooks are where agent B reports what it does. Every field may be nil.
type Hooks struct {
	// Logf receives agent-level events.
	Logf func(format string, args ...any)
	// Trace receives every ABP frame (abp.Config.Trace).
	Trace func(abp.TraceEvent)
	// Ready is called once the listener is up, with its address.
	Ready func(addr net.Addr)
}

// Run serves until ctx ends.
func Run(ctx context.Context, o Options, h Hooks) error {
	logf := h.Logf
	if logf == nil {
		logf = func(string, ...any) {}
	}
	cd, err := ParseCodec(o.Codec)
	if err != nil {
		return err
	}
	cfg := abp.Config{AgentID: "agent-b", Codec: cd}
	if o.Bench {
		cfg = abp.BenchConfig("agent-b", cd)
	}
	cfg.DisablePriority = o.NoPriority
	cfg.NotSentLowat = o.Lowat
	cfg.Trace = h.Trace
	srv := abp.NewServer(cfg)
	abpskills.Register(srv, skills.Default())
	srv.HandleSkill("build", "accepts a build job and pushes a notice when its artifact is ready", build(logf))
	srv.HandleSkill("file", "sends "+LogFileName+", the mobile client's connection log (params: size)", serveFile)
	if o.LLM != "" {
		lc := &llm.Client{URL: o.Ollama, Model: o.LLM, MaxTokens: o.MaxTokens}
		logf("agent-b: loading %s", o.LLM)
		if err := lc.Warm(ctx); err != nil {
			return err
		}
		llm.Serve(srv, lc, llm.WithLang(o.Persona, o.Lang), logf)
		logf("agent-b: chat skill on %s via %s", o.LLM, o.Ollama)
	}

	ln, err := net.Listen("tcp", o.Addr)
	if err != nil {
		return err
	}
	if o.TLS {
		pair, err := tlsutil.SelfSigned()
		if err != nil {
			return err
		}
		if o.CertOut != "" {
			if err := os.WriteFile(o.CertOut, pair.CertPEM, 0o644); err != nil {
				return err
			}
		}
		ln = tls.NewListener(ln, pair.Server)
	}
	go func() { <-ctx.Done(); srv.Close() }()

	logf("agent-b: ABP on %s (codec %s, tls %v, max_streams %d, priority %v, lowat %d)",
		ln.Addr(), cd, o.TLS, cfg.MaxStreams, !o.NoPriority, o.Lowat)
	if h.Ready != nil {
		h.Ready(ln.Addr())
	}
	if err := srv.Serve(ln); err != nil && ctx.Err() == nil {
		return err
	}
	return nil
}

// build answers at once that the job was accepted, then, 300 ms later,
// opens a push stream that agent A never asked for: "artifact for task N
// is ready" (demo step 3, §3.6).
func build(logf func(string, ...any)) abp.Handler {
	return func(ctx context.Context, req *abp.Request, w *abp.UpdateWriter) error {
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
}

// ParseCodec maps a codec name, msgpack or json, to its HELLO ID.
func ParseCodec(s string) (frame.Codec, error) {
	switch s {
	case "msgpack":
		return frame.CodecMsgPack, nil
	case "json":
		return frame.CodecJSON, nil
	}
	return 0, &frame.Error{Code: frame.ErrUnsupportedCodec, Msg: s}
}
