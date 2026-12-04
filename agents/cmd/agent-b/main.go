// Command agent-b is the ABP server agent: it serves the built-in skills
// (echo, blob, generate, progress) over ABP.
//
//	agent-b -addr :7000
//	agent-b -addr :7443 -tls -cert-out cert.pem   # TLS with a self-signed certificate
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/abpskills"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/frame"
	"github.com/evolutionnn/abp-agent-protocol/internal/tlsutil"
)

func main() {
	var (
		addr      = flag.String("addr", ":7000", "listen address")
		codecName = flag.String("codec", "msgpack", "codec this side sends with: msgpack or json")
		bench     = flag.Bool("bench", true, "use the benchmark settings (1 MiB / 3 MiB windows, 1024 streams) instead of the spec defaults")
		useTLS    = flag.Bool("tls", false, "serve over TLS with a self-signed certificate")
		certOut   = flag.String("cert-out", "", "with -tls: write the certificate here for clients to trust")
	)
	flag.Parse()

	cd, err := parseCodec(*codecName)
	if err != nil {
		log.Fatal(err)
	}
	cfg := abp.Config{AgentID: "agent-b", Codec: cd}
	if *bench {
		cfg = abp.BenchConfig("agent-b", cd)
	}
	srv := abp.NewServer(cfg)
	abpskills.Register(srv, skills.Default())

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

	log.Printf("agent-b: ABP on %s (codec %s, tls %v, max_streams %d)", ln.Addr(), cd, *useTLS, cfg.MaxStreams)
	if err := srv.Serve(ln); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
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
