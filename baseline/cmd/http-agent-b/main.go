// Command http-agent-b runs the HTTP baseline server: the built-in skills
// over JSON-RPC 2.0 + SSE, for h1, h2 (TLS) or h2c.
//
//	http-agent-b -proto h2c -addr :9000
//	http-agent-b -proto h2 -addr :9443 -cert-out cert.pem   # self-signed
//	http-agent-b -proto h1 -tls -cert cert.pem -key key.pem
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpconf"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpserver"
	"github.com/evolutionnn/abp-agent-protocol/baseline/jsonrpc"
	"github.com/evolutionnn/abp-agent-protocol/internal/tlsutil"
)

func main() {
	var (
		addr      = flag.String("addr", ":9000", "listen address")
		protoFlag = flag.String("proto", "h2c", "protocol: h1, h2 (TLS) or h2c (cleartext)")
		useTLS    = flag.Bool("tls", false, "serve h1 over TLS (h2 always uses TLS, h2c never does)")
		certFile  = flag.String("cert", "", "TLS certificate PEM file (default: a new self-signed certificate)")
		keyFile   = flag.String("key", "", "TLS key PEM file")
		certOut   = flag.String("cert-out", "", "write the self-signed certificate here, for clients to trust")
		pushEvery = flag.Duration("push-every", 0, "publish a demo event on /events at this interval (0: off)")
	)
	flag.Parse()
	if err := run(*addr, *protoFlag, *useTLS, *certFile, *keyFile, *certOut, *pushEvery); err != nil {
		log.Fatal(err)
	}
}

func run(addr, protoFlag string, useTLS bool, certFile, keyFile, certOut string, pushEvery time.Duration) error {
	proto, err := httpconf.Parse(protoFlag)
	if err != nil {
		return err
	}
	if proto == httpconf.H2 {
		useTLS = true
	}
	if proto == httpconf.H2C && useTLS {
		return errors.New("-tls with h2c: use -proto h2 for HTTP/2 over TLS")
	}

	var tlsCfg *tls.Config
	if useTLS {
		pair, err := loadOrCreateCert(certFile, keyFile, certOut)
		if err != nil {
			return err
		}
		tlsCfg = pair.Server
	}

	app := httpserver.New(skills.Default())
	srv, err := httpserver.NewHTTPServer(app, proto, tlsCfg)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if pushEvery > 0 {
		go publishLoop(ctx, app, pushEvery)
	}

	log.Printf("http-agent-b: %s on %s (tls=%v), settings %v", proto, ln.Addr(), tlsCfg != nil,
		httpconf.Settings(proto, 0))
	errc := make(chan error, 1)
	go func() { errc <- httpserver.Serve(srv, ln) }()
	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			return err
		}
		if err := <-errc; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}

func loadOrCreateCert(certFile, keyFile, certOut string) (*tlsutil.Pair, error) {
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
	pair, err := tlsutil.SelfSigned()
	if err != nil {
		return nil, err
	}
	if certOut != "" {
		if err := os.WriteFile(certOut, pair.CertPEM, 0o644); err != nil {
			return nil, err
		}
		log.Printf("wrote self-signed certificate to %s", certOut)
	}
	return pair, nil
}

// publishLoop sends a demo push event, like ABP's "artifact for task N is
// ready" push stream in the demo script (§4.4).
func publishLoop(ctx context.Context, app *httpserver.Server, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	var seq uint32
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			seq++
			app.Publish(jsonrpc.Event{Update: jsonrpc.Update{
				Seq:  seq,
				Text: fmt.Sprintf("event %d at %s", seq, time.Now().Format(time.RFC3339Nano)),
			}})
		}
	}
}
