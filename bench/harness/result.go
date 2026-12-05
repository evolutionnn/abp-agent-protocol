package harness

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
)

// SchemaVersion names the layout of Result. Bump it whenever a field is
// renamed or its meaning changes, so the analysis scripts can tell old
// result files apart.
const SchemaVersion = "abpbench/v1"

// MinSamplesP99 is the number of samples a run needs before its p99 is
// reported as reliable (§4.6). Runs with fewer get a warning.
const MinSamplesP99 = 1000

// Result is one benchmark run: one JSON line in the results file.
type Result struct {
	Schema string    `json:"schema"`
	RunID  string    `json:"run_id"`
	Time   time.Time `json:"time"`
	// OK is false if any check failed: see Failures.
	OK       bool     `json:"ok"`
	Failures []string `json:"failures"`
	// Warnings do not fail the run but limit what it can be used for, for
	// example too few samples for a p99.
	Warnings []string `json:"warnings"`

	Params Params            `json:"params"`
	Tags   map[string]string `json:"tags"`
	// Settings are the protocol settings in effect (windows, frame size,
	// stream limit, pool size, TLS, codec).
	Settings map[string]any `json:"settings"`
	Metrics  Metrics        `json:"metrics"`
	Env      Env            `json:"env"`

	latHist, ttfbHist *hdrhistogram.Histogram
}

// Hists returns the run's raw histograms, for the file next to the results.
func (r *Result) Hists() HistRecord {
	return HistRecord{RunID: r.RunID, Unit: "us", Latency: encodeHist(r.latHist), TTFB: encodeHist(r.ttfbHist)}
}

// Params are the inputs of a run.
type Params struct {
	Proto        string  `json:"proto"`
	Workload     string  `json:"workload"`
	Concurrency  int     `json:"concurrency"`
	Payload      int     `json:"payload"`
	PayloadKind  string  `json:"payload_kind,omitempty"`
	Updates      int     `json:"updates,omitempty"`
	TokenDelayMS int     `json:"token_delay_ms,omitempty"`
	DurationS    float64 `json:"duration_s"`
	WarmupS      float64 `json:"warmup_s"`
	TLS          bool    `json:"tls"`
	Codec        string  `json:"codec"`
	H1Pool       int     `json:"h1_pool,omitempty"`
	Addr         string  `json:"addr"`
	// The hol workload (experiment 5): probes per second, background bulk
	// streams and their transfer size.
	ProbeRate   float64 `json:"probe_rate,omitempty"`
	BulkStreams int     `json:"bulk_streams,omitempty"`
	BulkSize    int     `json:"bulk_size,omitempty"`
}

// Metrics are the measurements of a run. Everything except ConnectUS and
// TCPConns covers only the measurement window, after the warmup.
type Metrics struct {
	// WindowS is the measurement window's length in seconds.
	WindowS float64 `json:"window_s"`
	// Tasks is the number of tasks that completed inside the window.
	Tasks int64 `json:"tasks"`
	// Errors is the number of tasks that failed inside the window.
	Errors int64 `json:"errors"`
	// ErrorSamples holds the first few error messages.
	ErrorSamples []string `json:"error_samples,omitempty"`
	// TasksPerS is Tasks / WindowS.
	TasksPerS float64 `json:"tasks_per_s"`
	// PayloadBytes is the application payload carried by those tasks, in
	// both directions (request data + response data), before encoding.
	PayloadBytes int64 `json:"payload_bytes"`
	// PayloadMBPerS is PayloadBytes / WindowS in MB/s (10^6 bytes).
	PayloadMBPerS float64 `json:"payload_mb_per_s"`

	// LatencyUS is the time from a task's start to its final update.
	LatencyUS Summary `json:"latency_us"`
	// TTFBUS is the time from a task's start to its first update. Only
	// recorded for the stream workload.
	TTFBUS *Summary `json:"ttfb_us,omitempty"`

	// Wire is what the client's connections carried after the cold start:
	// warmup, window and drain. See Wire.
	Wire Wire `json:"wire"`
	// TCPConns is the number of TCP connections the client opened during
	// the whole run.
	TCPConns int64 `json:"tcp_conns"`
	// ConnectUS is the cold start: TCP + TLS + protocol handshake + one
	// small echo task, measured once before the warmup.
	ConnectUS float64 `json:"connect_us"`

	// ClientCPU is the client process's CPU use in the window.
	ClientCPU *CPU `json:"client_cpu,omitempty"`
	// Server is the server's side of the window, read from its admin
	// endpoint. Nil when the run has no admin address.
	Server *ServerWindow `json:"server,omitempty"`

	// Background is the hol workload's bulk load in the window. The
	// measured tasks (Tasks, LatencyUS) are then the probes.
	Background *Background `json:"background,omitempty"`
}

// Background is load that is generated but not measured as tasks: the hol
// workload's back-to-back bulk transfers.
type Background struct {
	Tasks         int64   `json:"tasks"`
	Errors        int64   `json:"errors"`
	PayloadBytes  int64   `json:"payload_bytes"`
	PayloadMBPerS float64 `json:"payload_mb_per_s"`
}

// Summary describes a latency distribution in microseconds.
type Summary struct {
	Count int64   `json:"count"`
	Min   float64 `json:"min"`
	Mean  float64 `json:"mean"`
	P50   float64 `json:"p50"`
	P95   float64 `json:"p95"`
	P99   float64 `json:"p99"`
	P999  float64 `json:"p999"`
	Max   float64 `json:"max"`
}

// Wire counts the bytes on the client's TCP connections (beneath TLS)
// from the end of the cold start until every task has finished, and the
// tasks that finished in that span. Using the whole span rather than the
// window avoids an edge error from tasks in flight when the window opens
// and closes. Connection setup is excluded; it is in ConnectUS.
type Wire struct {
	BytesOut int64 `json:"bytes_out"`
	BytesIn  int64 `json:"bytes_in"`
	// Tasks and PayloadBytes count every successful task in the span.
	Tasks        int64 `json:"tasks"`
	PayloadBytes int64 `json:"payload_bytes"`
	// BytesPerTask is (BytesIn + BytesOut) / Tasks.
	BytesPerTask float64 `json:"bytes_per_task"`
	// OverheadRatio is (BytesIn + BytesOut) / PayloadBytes: 1.0 would
	// mean the protocol added nothing to the payload.
	OverheadRatio float64 `json:"overhead_ratio"`
}

// CPU is the CPU time a process used in the window.
type CPU struct {
	UserS float64 `json:"user_s"`
	SysS  float64 `json:"sys_s"`
	// USPerTask is (UserS + SysS) / Tasks, in microseconds.
	USPerTask float64 `json:"us_per_task"`
}

// ServerWindow is the change in the server's stats over the window.
type ServerWindow struct {
	CPU      *CPU  `json:"cpu,omitempty"`
	BytesIn  int64 `json:"bytes_in"`
	BytesOut int64 `json:"bytes_out"`
	// Conns is the number of connections the server accepted in the window.
	Conns int64 `json:"conns"`
	// Goroutines is the server's goroutine count at the end of the window.
	Goroutines int `json:"goroutines"`
}

// Env describes where the run happened.
type Env struct {
	GoVersion  string `json:"go_version"`
	GOOS       string `json:"goos"`
	GOARCH     string `json:"goarch"`
	NumCPU     int    `json:"num_cpu"`
	GOMAXPROCS int    `json:"gomaxprocs"`
	CPUModel   string `json:"cpu_model,omitempty"`
	Commit     string `json:"commit,omitempty"`
	// Clock is the clock latencies were measured with.
	Clock string `json:"clock"`
}

// newHist returns a histogram for latencies in microseconds: 1 µs to
// 10 minutes, 3 significant digits.
func newHist() *hdrhistogram.Histogram {
	return hdrhistogram.New(1, int64(10*time.Minute/time.Microsecond), 3)
}

// recordUS records d in h, rounded to the nearest microsecond and clamped
// to the histogram's range.
func recordUS(h *hdrhistogram.Histogram, d time.Duration) {
	v := max((d + time.Microsecond/2).Microseconds(), 1)
	v = min(v, h.HighestTrackableValue())
	_ = h.RecordValue(v)
}

func summarize(h *hdrhistogram.Histogram) Summary {
	if h.TotalCount() == 0 {
		return Summary{}
	}
	return Summary{
		Count: h.TotalCount(),
		Min:   float64(h.Min()),
		Mean:  h.Mean(),
		P50:   float64(h.ValueAtQuantile(50)),
		P95:   float64(h.ValueAtQuantile(95)),
		P99:   float64(h.ValueAtQuantile(99)),
		P999:  float64(h.ValueAtQuantile(99.9)),
		Max:   float64(h.Max()),
	}
}

// HistRecord is one line of the histograms file written next to the
// results: the raw HDR histograms of a run, in HdrHistogram's V2
// compressed encoding (base64), so percentiles can be recomputed or merged
// across repeats later.
type HistRecord struct {
	RunID   string `json:"run_id"`
	Unit    string `json:"unit"`
	Latency string `json:"latency"`
	TTFB    string `json:"ttfb,omitempty"`
}

func encodeHist(h *hdrhistogram.Histogram) string {
	if h == nil {
		return ""
	}
	b, err := h.Encode(hdrhistogram.V2CompressedEncodingCookieBase)
	if err != nil {
		return ""
	}
	return string(b)
}

// DecodeHist decodes a histogram from a HistRecord field.
func DecodeHist(s string) (*hdrhistogram.Histogram, error) {
	return hdrhistogram.Decode([]byte(s))
}

// AppendJSONL appends v as one JSON line to the file at path, creating it
// if needed.
func AppendJSONL(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// HistPath returns the histograms file that belongs to a results file:
// results/exp3.jsonl -> results/exp3.hist.jsonl.
func HistPath(out string) string {
	return strings.TrimSuffix(out, ".jsonl") + ".hist.jsonl"
}

func newRunID(t time.Time) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return t.UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(b[:])
}

// CurrentEnv describes this process's environment. commit overrides the
// VCS revision found in the build info (empty in Docker builds, which do
// not copy .git).
func CurrentEnv(commit string) Env {
	e := Env{
		GoVersion:  runtime.Version(),
		GOOS:       runtime.GOOS,
		GOARCH:     runtime.GOARCH,
		NumCPU:     runtime.NumCPU(),
		GOMAXPROCS: runtime.GOMAXPROCS(0),
		CPUModel:   cpuModel(),
		Commit:     commit,
		Clock:      clockName,
	}
	if e.Commit == "" {
		if bi, ok := debug.ReadBuildInfo(); ok {
			var rev, dirty string
			for _, s := range bi.Settings {
				switch s.Key {
				case "vcs.revision":
					rev = s.Value
				case "vcs.modified":
					if s.Value == "true" {
						dirty = "-dirty"
					}
				}
			}
			if rev != "" {
				e.Commit = rev + dirty
			}
		}
	}
	return e
}

func cpuModel() string {
	if runtime.GOOS == "windows" {
		return os.Getenv("PROCESSOR_IDENTIFIER")
	}
	f, err := os.Open("/proc/cpuinfo")
	if err != nil {
		return ""
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		k, v, ok := strings.Cut(sc.Text(), ":")
		if ok && strings.TrimSpace(k) == "model name" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}
