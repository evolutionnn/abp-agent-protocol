// Package httpserver is the HTTP baseline server: JSON-RPC 2.0 over
// POST /rpc, with SSE streaming, plus GET /events for server-initiated
// messages (IMPLEMENTATION_PLAN.md §4.5).
//
// It serves the same skills package as the ABP server, so the workloads are
// identical and only the protocol differs.
package httpserver

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpconf"
	"github.com/evolutionnn/abp-agent-protocol/baseline/jsonrpc"
)

// MaxRequestBody bounds a POST /rpc body: the largest skill payload in base64,
// plus room for the rest of the request.
const MaxRequestBody = skills.MaxSize/3*4 + 1<<20

// subscriberBuffer is how many events a slow /events subscriber may fall
// behind before new events are dropped for it.
const subscriberBuffer = 256

// Server handles the baseline's HTTP endpoints. Create it with New.
type Server struct {
	reg skills.Registry
	mux *http.ServeMux

	mu   sync.Mutex
	subs map[chan []byte]struct{}

	dropped atomic.Uint64
}

// New returns a server for the skills in reg.
func New(reg skills.Registry) *Server {
	s := &Server{reg: reg, mux: http.NewServeMux(), subs: make(map[chan []byte]struct{})}
	s.mux.HandleFunc("POST /rpc", s.handleRPC)
	s.mux.HandleFunc("GET /events", s.handleEvents)
	return s
}

// ServeHTTP implements http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

func (s *Server) handleRPC(w http.ResponseWriter, r *http.Request) {
	var req jsonrpc.Request
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, MaxRequestBody))
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, errorResponse(nil, jsonrpc.CodeParseError, err.Error()))
		return
	}
	if req.JSONRPC != jsonrpc.Version || req.ID == nil {
		writeJSON(w, errorResponse(req.ID, jsonrpc.CodeInvalidRequest, `need "jsonrpc":"2.0" and an id`))
		return
	}
	name, ok := jsonrpc.SkillName(req.Method)
	skill := s.reg[name]
	if !ok || skill == nil {
		writeJSON(w, errorResponse(req.ID, jsonrpc.CodeMethodNotFound, "unknown method "+req.Method))
		return
	}
	params, err := req.Params.SkillParams()
	if err != nil {
		writeJSON(w, errorResponse(req.ID, jsonrpc.CodeInvalidParams, err.Error()))
		return
	}
	if wantsSSE(r) {
		s.stream(w, r, req.ID, skill, params)
	} else {
		s.unary(w, r, req.ID, skill, params)
	}
}

var errStreamRequired = errors.New("this skill sends more than one update; request it with Accept: text/event-stream")

// unary runs a skill that emits exactly one update and returns it as a
// single JSON response.
func (s *Server) unary(w http.ResponseWriter, r *http.Request, id *int64, skill skills.Skill, p skills.Params) {
	var result *jsonrpc.Update
	err := skill.Run(r.Context(), p, func(u skills.Update) error {
		if result != nil {
			return errStreamRequired
		}
		wu := jsonrpc.FromSkillUpdate(u)
		result = &wu
		return nil
	})
	if err != nil {
		writeJSON(w, runErrorResponse(id, err))
		return
	}
	if result == nil {
		writeJSON(w, errorResponse(id, jsonrpc.CodeInternal, "skill emitted no update"))
		return
	}
	writeJSON(w, &jsonrpc.Response{JSONRPC: jsonrpc.Version, ID: id, Result: result})
}

// stream runs a skill and sends one SSE event per update, flushing after
// each one.
func (s *Server) stream(w http.ResponseWriter, r *http.Request, id *int64, skill skills.Skill, p skills.Params) {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)

	var buf []byte
	send := func(resp *jsonrpc.Response) error {
		var err error
		if buf, err = jsonrpc.AppendSSE(buf[:0], resp); err != nil {
			return err
		}
		if _, err = w.Write(buf); err != nil {
			return err
		}
		return rc.Flush()
	}
	err := skill.Run(r.Context(), p, func(u skills.Update) error {
		wu := jsonrpc.FromSkillUpdate(u)
		return send(&jsonrpc.Response{JSONRPC: jsonrpc.Version, ID: id, Result: &wu})
	})
	if err != nil && r.Context().Err() == nil {
		// Best effort: the stream may already be broken.
		_ = send(runErrorResponse(id, err))
	}
}

func wantsSSE(r *http.Request) bool {
	return strings.Contains(r.Header.Get("Accept"), "text/event-stream")
}

// handleEvents is a long-lived SSE subscription for server-initiated
// messages: the HTTP counterpart of ABP push streams (§3.6).
func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	// Register before sending the headers: once the client has the
	// response, every event published from then on reaches it.
	ch := make(chan []byte, subscriberBuffer)
	s.mu.Lock()
	s.subs[ch] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.subs, ch)
		s.mu.Unlock()
	}()

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)
	rc := http.NewResponseController(w)

	// A comment makes the headers go out at once on every protocol.
	if _, err := w.Write([]byte(": subscribed\n\n")); err != nil {
		return
	}
	if rc.Flush() != nil {
		return
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			if _, err := w.Write(ev); err != nil {
				return
			}
			if rc.Flush() != nil {
				return
			}
		}
	}
}

// Publish sends an event to every current /events subscriber. It never
// blocks: a subscriber that has fallen subscriberBuffer events behind misses
// this one (see Dropped). It returns the number of subscribers that got it.
func (s *Server) Publish(ev jsonrpc.Event) (int, error) {
	b, err := jsonrpc.AppendSSE(nil, &jsonrpc.Notification{
		JSONRPC: jsonrpc.Version, Method: jsonrpc.EventMethod, Params: ev,
	})
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for ch := range s.subs {
		select {
		case ch <- b:
			n++
		default:
			s.dropped.Add(1)
		}
	}
	return n, nil
}

// Subscribers returns the number of open /events subscriptions.
func (s *Server) Subscribers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.subs)
}

// Dropped returns how many events were dropped for slow subscribers.
func (s *Server) Dropped() uint64 { return s.dropped.Load() }

func errorResponse(id *int64, code int, msg string) *jsonrpc.Response {
	return &jsonrpc.Response{JSONRPC: jsonrpc.Version, ID: id, Error: &jsonrpc.Error{Code: code, Message: msg}}
}

func runErrorResponse(id *int64, err error) *jsonrpc.Response {
	switch {
	case errors.Is(err, skills.ErrInvalidParams):
		return errorResponse(id, jsonrpc.CodeInvalidParams, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return errorResponse(id, jsonrpc.CodeCancelled, err.Error())
	case errors.Is(err, errStreamRequired):
		return errorResponse(id, jsonrpc.CodeInvalidRequest, err.Error())
	}
	return errorResponse(id, jsonrpc.CodeInternal, err.Error())
}

// writeJSON sends a complete JSON response with a Content-Length, so
// HTTP/1.1 does not need chunked encoding for unary calls.
func writeJSON(w http.ResponseWriter, resp *jsonrpc.Response) {
	b, err := json.Marshal(resp)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	h := w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", fmt.Sprint(len(b)))
	w.Write(b)
}

// NewHTTPServer returns an http.Server for handler, configured for protocol
// p with the shared settings from httpconf. tlsCfg must hold a certificate
// for h2, must be nil for h2c, and is optional for h1.
func NewHTTPServer(handler http.Handler, p httpconf.Proto, tlsCfg *tls.Config) (*http.Server, error) {
	if err := checkTLS(p, tlsCfg); err != nil {
		return nil, err
	}
	return &http.Server{
		Handler:           handler,
		Protocols:         p.Protocols(),
		HTTP2:             httpconf.ServerHTTP2(),
		TLSConfig:         tlsCfg,
		ReadHeaderTimeout: 10 * time.Second,
	}, nil
}

// Serve serves srv on ln, over TLS if srv.TLSConfig is set.
func Serve(srv *http.Server, ln net.Listener) error {
	if srv.TLSConfig != nil {
		return srv.ServeTLS(ln, "", "")
	}
	return srv.Serve(ln)
}

func checkTLS(p httpconf.Proto, tlsCfg *tls.Config) error {
	switch {
	case p == httpconf.H2 && tlsCfg == nil:
		return errors.New("h2 needs TLS; use h2c for cleartext HTTP/2")
	case p == httpconf.H2C && tlsCfg != nil:
		return errors.New("h2c is cleartext; use h2 for HTTP/2 over TLS")
	}
	return nil
}
