package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/agentb"
	"github.com/evolutionnn/abp-agent-protocol/agents/chatdemo"
	"github.com/evolutionnn/abp-agent-protocol/agents/demolog"
)

// KindReady is agent B's first line once it listens: Text is its address.
const KindReady = "ready"

// wireEvent is how agent B sends an event to demo-web: one JSON line on
// stdout, with the event's time, which chatdemo.Event does not marshal.
type wireEvent struct {
	chatdemo.Event
	AtNS int64 `json:"at_ns"`
}

// runAgentB is `demo-web agent-b ...`: agent B as a child process of
// demo-web. It takes agent-b's flags, appends to the trace log like agent-b,
// and also writes every frame and event to stdout as JSON. It stops when its
// stdin closes, so it never outlives demo-web.
func runAgentB(args []string) {
	fs := flag.NewFlagSet("agent-b", flag.ExitOnError)
	o := agentb.Flags(fs)
	logDir := fs.String("log-dir", "logs", "append every ABP frame and event to <dir>/"+demolog.TraceFile+"; empty = off")
	fs.Parse(args)

	var mu sync.Mutex
	enc := json.NewEncoder(os.Stdout)
	emit := func(e chatdemo.Event) {
		if e.At.IsZero() {
			e.At = time.Now()
		}
		mu.Lock()
		defer mu.Unlock()
		enc.Encode(wireEvent{Event: e, AtNS: e.At.UnixNano()})
	}
	trace, err := demolog.Open(*logDir, demolog.TraceFile, "agent-b")
	if err != nil {
		emit(chatdemo.Event{Kind: chatdemo.KindError, Agent: "agent-b", Text: err.Error()})
		os.Exit(1)
	}
	defer trace.Close()
	trace.Start("server started by demo-web")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		io.Copy(io.Discard, os.Stdin)
		stop()
	}()
	h := agentb.Hooks{
		Logf: func(format string, args ...any) {
			trace.Event(format, args...)
			emit(chatdemo.Event{Kind: chatdemo.KindLog, Agent: "agent-b", Text: fmt.Sprintf(format, args...)})
		},
		Trace: func(e abp.TraceEvent) {
			trace.Trace(e)
			emit(chatdemo.FrameEvent("agent-b", e))
		},
		Ready: func(addr net.Addr) {
			emit(chatdemo.Event{Kind: KindReady, Agent: "agent-b", Text: addr.String(), Info: map[string]any{"pid": os.Getpid()}})
		},
	}
	if err := agentb.Run(ctx, *o, h); err != nil {
		trace.Event("error: %v", err)
		emit(chatdemo.Event{Kind: chatdemo.KindError, Agent: "agent-b", Text: err.Error()})
		os.Exit(1)
	}
}
