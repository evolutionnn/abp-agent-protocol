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
//
// With -llm, steps 2-4 give way to agent A working on a task with a real
// language model (Ollama) by talking with agent B's model (agent-b -llm);
// every reply of agent B streams over ABP. Agent A decides itself when to ask
// agent B for its connection log (sent on a low-priority stream while the
// talk goes on) and when its task is done; -max-rounds is the safety limit.
// It cancels the first reply of agent B that runs too long (-interrupt).
//
//	agent-a -addr 127.0.0.1:7000 -llm qwen2.5:1.5b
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
	"github.com/evolutionnn/abp-agent-protocol/agents/chatdemo"
	"github.com/evolutionnn/abp-agent-protocol/agents/demolog"
	"github.com/evolutionnn/abp-agent-protocol/agents/llm"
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
		chat      chatOpts
	)
	flag.StringVar(&chat.model, "llm", "", "talk with agent-b's language model through this Ollama model, e.g. llama3.2:1b")
	flag.StringVar(&chat.ollama, "ollama", llm.URLFromEnv(), "with -llm: Ollama base URL")
	flag.StringVar(&chat.task, "task", llm.DefaultTask, "with -llm: agent A's task")
	flag.StringVar(&chat.lang, "lang", "en", "with -llm: language of agent A, en or tr (start agent-b with the same -lang)")
	flag.IntVar(&chat.maxRounds, "max-rounds", chatdemo.DefaultMaxRounds, "with -llm: safety limit on rounds, if agent A does not end the conversation itself")
	flag.IntVar(&chat.interrupt, "interrupt", 40, "with -llm: cancel the first reply of agent B that runs past this many chunks; 0 = never")
	flag.IntVar(&chat.file, "file", 1<<20, "with -llm: size of the log agent A may ask agent B for; 0 = none")
	flag.IntVar(&chat.maxTokens, "llm-max-tokens", 80, "with -llm: longest reply of agent A in tokens")
	flag.BoolVar(&chat.color, "color", true, "with -llm: colour the two agents")
	flag.StringVar(&chat.logDir, "log-dir", "logs", "append every ABP frame and event to <dir>/"+demolog.TraceFile+
		" and, with -llm, the conversation to <dir>/"+demolog.ConversationFile+"; empty = off")
	flag.Parse()
	var err error
	if trace, err = demolog.Open(chat.logDir, demolog.TraceFile, "agent-a"); err != nil {
		log.Fatal(err)
	}
	defer trace.Close()
	if err := run(*addr, *codecName, *certFile, *blobSize, *tokens, chat); err != nil {
		trace.Event("error: %v", err)
		trace.Close()
		log.Fatal(err)
	}
	if trace != nil {
		fmt.Printf("\nABP frames logged to %s\n", trace.Path())
	}
}

var (
	start = time.Now()
	// trace is the ABP log (-log-dir); nil when off.
	trace *demolog.Log
)

// say prints a demo line and appends it to the ABP log.
func say(format string, args ...any) {
	fmt.Printf("[%7.1f ms] %s\n", float64(time.Since(start).Microseconds())/1000, fmt.Sprintf(format, args...))
	trace.Event(format, args...)
}

func run(addr, codecName, certFile string, blobSize, tokens int, chat chatOpts) error {
	limit := 60 * time.Second
	if chat.model != "" {
		limit = 10 * time.Minute // models are slow to load the first time
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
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
	if trace != nil {
		mode := "mock demo"
		if chat.model != "" {
			mode = "language-model demo with " + chat.model
		}
		trace.Start(mode + ", connecting to " + addr)
		cfg.Trace = trace.Trace
	}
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
	if chat.model != "" {
		return chatDemo(ctx, c, chat)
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
