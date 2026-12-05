// Command agent-a is the ABP client agent and the live demo for the
// presentation (IMPLEMENTATION_PLAN.md §4.4). Start agent-b first, then:
//
//	agent-a -addr 127.0.0.1:7000
//
// The demo:
//  1. connects and prints agent-b's HELLO and capabilities;
//  2. starts a low-priority 1 MiB blob and a high-priority generate at the
//     same time, on the same connection, and prints when each piece arrives;
//  3. asks for a build; agent-b later pushes "artifact ready" on a stream
//     agent-a never opened;
//  4. starts a progress task and cancels it.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/abpskills"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/frame"
)

func main() {
	var (
		addr      = flag.String("addr", "127.0.0.1:7000", "agent-b address")
		codecName = flag.String("codec", "msgpack", "codec this side sends with: msgpack or json")
		certFile  = flag.String("tls-cert", "", "connect over TLS, trusting this PEM certificate (from agent-b -cert-out)")
		blobSize  = flag.Int("blob", 1<<20, "size of the low-priority blob in bytes")
		tokens    = flag.Int("tokens", 10, "tokens for the high-priority generate")
	)
	flag.Parse()
	if err := run(*addr, *codecName, *certFile, *blobSize, *tokens); err != nil {
		log.Fatal(err)
	}
}

var start = time.Now()

func say(format string, args ...any) {
	fmt.Printf("[%7.1f ms] %s\n", float64(time.Since(start).Microseconds())/1000, fmt.Sprintf(format, args...))
}

func run(addr, codecName, certFile string, blobSize, tokens int) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	cd := frame.CodecMsgPack
	if codecName == "json" {
		cd = frame.CodecJSON
	}
	pushes := make(chan string, 4)
	// The benchmark windows (1 MiB per stream, 3 MiB per connection), as in
	// agent-b: with the 64 KiB defaults a 50 ms RTT would cap one stream at
	// about 1.3 MB/s (§2.5).
	cfg := abp.BenchConfig("agent-a", cd)
	cfg.OnPush = func(ctx context.Context, p *abp.PushStream) {
		for {
			u, err := p.Recv(ctx)
			if err != nil {
				return
			}
			say("push     <- stream %d (about task %d): %q", p.StreamID(), u.RelatedStream, u.Data)
			if u.Final {
				pushes <- string(u.Data)
				return
			}
		}
	}
	if certFile != "" {
		pem, err := os.ReadFile(certFile)
		if err != nil {
			return err
		}
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(pem)
		cfg.TLS = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
	}

	// 1. Connect.
	fmt.Println("== 1. Connect and discover skills")
	c, err := abp.Dial(ctx, addr, cfg)
	if err != nil {
		return err
	}
	defer c.Close()
	say("TCP connected, HELLO sent (codec %s)", cd)
	hello, err := c.PeerHello(ctx)
	if err != nil {
		return err
	}
	say("HELLO+ACK from %q: max_frame_size %d, max_streams %d, codec %s",
		hello.AgentID, hello.MaxFrameSize, hello.MaxStreams, hello.Codec)
	caps, err := c.PeerCapabilities(ctx)
	if err != nil {
		return err
	}
	for _, s := range caps {
		say("  skill %-9s %s", s.Name, s.Desc)
	}
	if rtt, err := c.Ping(ctx); err == nil {
		say("PING round trip %v", rtt)
	}

	// 2. A bulk transfer and a stream of tokens at the same time.
	fmt.Println()
	fmt.Printf("== 2. 1 MiB blob (priority 7) and generate (priority 0) on one connection\n")
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		say("blob     -> request (%d bytes, priority 7)", blobSize)
		err := abpskills.Stream(ctx, c, "blob", skills.Params{Size: blobSize}, func(u skills.Update) error {
			say("blob     <- %d bytes received", len(u.Data))
			return nil
		}, abp.WithPriority(7))
		if err != nil {
			say("blob failed: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		say("generate -> request (%d tokens, 20 ms apart, priority 0)", tokens)
		var text strings.Builder
		err := abpskills.Stream(ctx, c, "generate", skills.Params{Tokens: tokens, TokenDelayMS: 20}, func(u skills.Update) error {
			text.Write(u.Data)
			say("generate <- token %2d %q", u.Seq, u.Data)
			return nil
		}, abp.WithPriority(0))
		if err != nil {
			say("generate failed: %v", err)
		} else {
			say("generate done: %q", strings.TrimSpace(text.String()))
		}
	}()
	wg.Wait()

	// 3. Push: agent-b opens a stream that agent-a never asked for.
	fmt.Println()
	fmt.Println("== 3. Push: agent-b announces an artifact nobody asked for")
	fp, body := abpskills.ToFrame(skills.Params{})
	bcall, err := c.Call(ctx, "build", fp, body)
	if err != nil {
		return err
	}
	if u, err := bcall.Recv(); err == nil {
		say("build    <- task %d: %q", bcall.StreamID(), u.Data)
	}
	select {
	case <-pushes:
	case <-time.After(5 * time.Second):
		say("no push arrived")
	}

	// 4. Cancel a long task.
	fmt.Println()
	fmt.Println("== 4. Start a progress task and cancel it")
	fp, body = abpskills.ToFrame(skills.Params{Steps: 100, StepDelayMS: 50})
	call, err := c.Call(ctx, "progress", fp, body)
	if err != nil {
		return err
	}
	cancelled := false
	for {
		u, err := call.Recv()
		if err != nil {
			var se *abp.StreamError
			if errors.As(err, &se) {
				say("progress ended by agent-b: %s (%s)", se.Code, se.Msg)
			} else {
				say("progress ended: %v", err)
			}
			break
		}
		say("progress <- %d%%", u.Progress)
		if u.Progress >= 10 && !cancelled {
			cancelled = true
			say("progress -> CANCEL")
			call.Cancel("user aborted")
		}
	}
	return nil
}
