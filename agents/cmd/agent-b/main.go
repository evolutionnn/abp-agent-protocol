// Command agent-b is the ABP server agent: it serves the built-in skills
// (echo, blob, generate, progress) over ABP.
//
//	agent-b -addr :7000
//	agent-b -addr :7443 -tls -cert-out cert.pem   # TLS with a self-signed certificate
//	agent-b -addr :7000 -llm qwen2.5:1.5b         # also serve chat from a real model (Ollama)
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"

	"github.com/evolutionnn/abp-agent-protocol/agents/agentb"
	"github.com/evolutionnn/abp-agent-protocol/agents/demolog"
)

func main() {
	o := agentb.Flags(flag.CommandLine)
	logDir := flag.String("log-dir", "logs", "append every ABP frame and event to <dir>/"+demolog.TraceFile+"; empty = off")
	flag.Parse()

	trace, err := demolog.Open(*logDir, demolog.TraceFile, "agent-b")
	if err != nil {
		log.Fatal(err)
	}
	defer trace.Close()
	trace.Start("server started")
	logf := func(format string, args ...any) {
		log.Printf(format, args...)
		trace.Event(format, args...)
	}
	h := agentb.Hooks{Logf: logf}
	if trace != nil {
		h.Trace = trace.Trace
		logf("agent-b: logging ABP frames to %s", trace.Path())
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := agentb.Run(ctx, *o, h); err != nil {
		trace.Event("error: %v", err)
		log.Fatal(err)
	}
}
