// Command demo-web is the web UI for the live demo: choose the models and
// options in the browser, watch two language models talk over ABP as a chat,
// with every frame on the wire beside it, and get a report on the session at
// the end.
//
//	go run ./agents/cmd/demo-web            # then open http://127.0.0.1:8080
//
// demo-web is agent A, the ABP client. For each session it starts agent B as
// a separate process (this same binary, run as `demo-web agent-b ...`) on a
// free port, so the conversation really crosses a TCP connection between two
// processes. Agent B reports its frames and events to demo-web as JSON lines
// on its stdout. Both agents also append to the usual log files
// (logs/abp-trace.log, logs/conversation.md).
//
// The models run in Ollama (https://ollama.com), which must be running:
// `ollama serve`.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"sort"
	"strings"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/agents/chatdemo"
	"github.com/evolutionnn/abp-agent-protocol/agents/llm"
)

//go:embed static
var static embed.FS

func main() {
	if len(os.Args) > 1 && os.Args[1] == "agent-b" {
		runAgentB(os.Args[2:])
		return
	}
	var (
		addr   = flag.String("addr", "127.0.0.1:8080", "address of the web UI")
		ollama = flag.String("ollama", llm.URLFromEnv(), "Ollama base URL")
		logDir = flag.String("log-dir", "logs", "append the ABP trace and the conversations to this directory; empty = off")
	)
	flag.Parse()
	exe, err := os.Executable()
	if err != nil {
		log.Fatal(err)
	}
	s := &server{ollama: *ollama, logDir: *logDir, exe: exe}

	mux := http.NewServeMux()
	sub, _ := fs.Sub(static, "static")
	mux.Handle("GET /", http.FileServerFS(sub))
	mux.HandleFunc("GET /api/config", s.config)
	mux.HandleFunc("POST /api/sessions", s.create)
	mux.HandleFunc("GET /api/sessions/{id}/events", s.events)
	mux.HandleFunc("POST /api/sessions/{id}/stop", s.stop)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	hs := &http.Server{Handler: mux}
	go func() {
		<-ctx.Done()
		s.stopAll()
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		hs.Shutdown(sctx)
	}()
	log.Printf("demo-web: open http://%s  (Ollama at %s)", ln.Addr(), *ollama)
	if err := hs.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

// model is one model Ollama has, for the UI's pickers.
type model struct {
	Name   string `json:"name"`
	Size   int64  `json:"size"`
	Params string `json:"params,omitempty"`
}

// config tells the UI which models exist and the defaults.
func (s *server) config(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{
		"ollama":     s.ollama,
		"persona_b":  llm.TeacherPersona,
		"tasks":      llm.Tasks,
		"max_rounds": chatdemo.DefaultMaxRounds,
		"max_time_s": chatdemo.DefaultMaxTime.Seconds(),
		"log_dir":    s.logDir,
	}
	models, err := listModels(r.Context(), s.ollama)
	if err != nil {
		out["error"] = fmt.Sprintf("Ollama is not reachable at %s: run `ollama serve` (%v)", s.ollama, err)
	}
	out["models"] = models
	// Agent A also makes the decisions: qwen2.5:1.5b does that reliably,
	// llama3.2:1b does not (it judges every answer a fix).
	out["default_a"] = pick(models, "qwen2.5:1.5b", 0)
	out["default_b"] = pick(models, "llama3.2:1b", 1)
	writeJSON(w, http.StatusOK, out)
}

func listModels(ctx context.Context, base string) ([]model, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/api/tags", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return []model{}, err
	}
	defer resp.Body.Close()
	var tags struct {
		Models []struct {
			Name    string `json:"name"`
			Size    int64  `json:"size"`
			Details struct {
				ParameterSize string `json:"parameter_size"`
			} `json:"details"`
		} `json:"models"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tags); err != nil {
		return []model{}, err
	}
	out := make([]model, 0, len(tags.Models))
	for _, m := range tags.Models {
		if strings.Contains(m.Name, "embed") {
			continue // embedding models cannot chat
		}
		out = append(out, model{Name: m.Name, Size: m.Size, Params: m.Details.ParameterSize})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Size < out[j].Size })
	return out, nil
}

// pick returns want if it is among models, else the i-th model, else "".
func pick(models []model, want string, i int) string {
	for _, m := range models {
		if m.Name == want {
			return want
		}
	}
	if len(models) == 0 {
		return ""
	}
	return models[min(i, len(models)-1)].Name
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

// childArgs builds the command line that starts agent B.
func childArgs(o RunOptions, ollama, logDir string) []string {
	args := []string{"agent-b", "-addr", "127.0.0.1:0", "-llm", o.ModelB, "-ollama", ollama,
		"-lang", o.Lang, "-codec", o.Codec, "-log-dir", logDir}
	if o.PersonaB != "" {
		args = append(args, "-persona", o.PersonaB)
	}
	if o.MaxTokensB > 0 {
		args = append(args, "-llm-max-tokens", fmt.Sprint(o.MaxTokensB))
	}
	return args
}

// command starts this binary as agent B. Closing its stdin, or an interrupt,
// stops it; it is killed 3 s later if it has not exited.
func command(ctx context.Context, exe string, args []string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, exe, args...)
	cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
	cmd.WaitDelay = 3 * time.Second
	return cmd
}
