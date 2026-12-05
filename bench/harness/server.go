package harness

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"runtime"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/abp"
	"github.com/evolutionnn/abp-agent-protocol/agents/abpskills"
	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpconf"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpserver"
	"github.com/evolutionnn/abp-agent-protocol/frame"
	"github.com/evolutionnn/abp-agent-protocol/internal/countconn"
)

// ServerConfig configures the benchmark server.
type ServerConfig struct {
	// Proto is the protocol to serve.
	Proto Proto
	// Addr is the listen address of the measured protocol.
	Addr string
	// AdminAddr, if set, serves GET /stats on a separate port, so reading
	// it never touches the measured connection.
	AdminAddr string
	// TLS, if set, holds the server certificate. Required for h2,
	// forbidden for h2c.
	TLS *tls.Config
	// Codec is the codec ABP sends with. Ignored by HTTP, which uses JSON.
	Codec frame.Codec
	// DisablePriority and NotSentLowat are ABP's experiment 5 switches
	// (abp.Config): priority off puts every stream on one level; lowat 0 is
	// the default 32 KiB, -1 turns TCP_NOTSENT_LOWAT off.
	DisablePriority bool
	NotSentLowat    int
}

// Server is a running benchmark server: the built-in skills over one
// protocol, with its connections counted.
type Server struct {
	cfg     ServerConfig
	counter countconn.Counter
	ln      net.Listener
	admin   net.Listener
	adminHS *http.Server
	closeFn func() error
	errc    chan error
}

// ServerStats is what GET /stats returns. The client reads it at both ends
// of the measurement window and stores the difference.
type ServerStats struct {
	Proto      string  `json:"proto"`
	TimeUnixNS int64   `json:"time_unix_ns"`
	CPUOK      bool    `json:"cpu_ok"`
	CPUUserS   float64 `json:"cpu_user_s"`
	CPUSysS    float64 `json:"cpu_sys_s"`
	countconn.Snapshot
	Goroutines int `json:"goroutines"`
	// ABP holds the ABP server's scheduler settings, so the client can
	// record them with the result. Nil for HTTP.
	ABP *ABPServerSettings `json:"abp,omitempty"`
}

// ABPServerSettings are the ABP server's experiment 5 switches.
type ABPServerSettings struct {
	Priority     bool `json:"priority"`
	NotSentLowat int  `json:"not_sent_lowat"` // bytes; -1 means off
}

// StartServer starts listening and serving. Close stops it.
func StartServer(cfg ServerConfig) (*Server, error) {
	switch {
	case cfg.Proto == ProtoH2 && cfg.TLS == nil:
		return nil, errors.New("h2 needs TLS; use h2c for cleartext HTTP/2")
	case cfg.Proto == ProtoH2C && cfg.TLS != nil:
		return nil, errors.New("h2c is cleartext; use h2 for HTTP/2 over TLS")
	}
	raw, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, errc: make(chan error, 1)}
	// Count beneath TLS: the wrapper sees the raw TCP bytes.
	s.ln = countconn.Listener(raw, &s.counter)

	switch cfg.Proto {
	case ProtoABP:
		acfg := abp.BenchConfig("abpbench-server", cfg.Codec)
		acfg.DisablePriority = cfg.DisablePriority
		acfg.NotSentLowat = cfg.NotSentLowat
		srv := abp.NewServer(acfg)
		abpskills.Register(srv, skills.Default())
		ln := s.ln
		if cfg.TLS != nil {
			ln = tls.NewListener(ln, cfg.TLS)
		}
		go func() { s.errc <- srv.Serve(ln) }()
		s.closeFn = srv.Close
	case ProtoH1, ProtoH2, ProtoH2C:
		hs, err := httpserver.NewHTTPServer(httpserver.New(skills.Default()), httpconf.Proto(cfg.Proto), cfg.TLS)
		if err != nil {
			raw.Close()
			return nil, err
		}
		go func() { s.errc <- httpserver.Serve(hs, s.ln) }()
		s.closeFn = func() error {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			if err := hs.Shutdown(ctx); err != nil {
				return hs.Close()
			}
			return nil
		}
	default:
		raw.Close()
		return nil, fmt.Errorf("unknown protocol %q", cfg.Proto)
	}

	if cfg.AdminAddr != "" {
		if err := s.startAdmin(); err != nil {
			s.Close()
			return nil, err
		}
	}
	return s, nil
}

func (s *Server) startAdmin() error {
	ln, err := net.Listen("tcp", s.cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("admin: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(s.Stats())
	})
	s.admin = ln
	s.adminHS = &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go s.adminHS.Serve(ln)
	return nil
}

// Stats returns the server's current counters.
func (s *Server) Stats() ServerStats {
	u, sy, ok := processCPU()
	st := ServerStats{
		Proto:      string(s.cfg.Proto),
		TimeUnixNS: time.Now().UnixNano(),
		CPUOK:      ok,
		CPUUserS:   u.Seconds(),
		CPUSysS:    sy.Seconds(),
		Snapshot:   s.counter.Snapshot(),
		Goroutines: runtime.NumGoroutine(),
	}
	if s.cfg.Proto == ProtoABP {
		lowat := s.cfg.NotSentLowat
		if lowat == 0 {
			lowat = abp.DefaultNotSentLowat
		}
		st.ABP = &ABPServerSettings{Priority: !s.cfg.DisablePriority, NotSentLowat: lowat}
	}
	return st
}

// Addr is the address the measured protocol listens on.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// AdminAddr is the admin endpoint's address, or "" if there is none.
func (s *Server) AdminAddr() string {
	if s.admin == nil {
		return ""
	}
	return s.admin.Addr().String()
}

// Err returns a channel that receives the serve loop's error when it stops.
func (s *Server) Err() <-chan error { return s.errc }

// Close stops the server and the admin endpoint.
func (s *Server) Close() error {
	if s.adminHS != nil {
		s.adminHS.Close()
	}
	var err error
	if s.closeFn != nil {
		err = s.closeFn()
	}
	s.ln.Close()
	return err
}

// fetchStats reads GET /stats from a server's admin endpoint.
func fetchStats(ctx context.Context, adminAddr string) (ServerStats, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+adminAddr+"/stats", nil)
	if err != nil {
		return ServerStats{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return ServerStats{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ServerStats{}, fmt.Errorf("admin /stats: %s", resp.Status)
	}
	var st ServerStats
	err = json.NewDecoder(resp.Body).Decode(&st)
	return st, err
}
