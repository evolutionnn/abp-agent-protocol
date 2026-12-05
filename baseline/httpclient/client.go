// Package httpclient is the HTTP baseline client for h1, h2 (over TLS) and
// h2c, configured with the shared settings from httpconf
// (IMPLEMENTATION_PLAN.md §4.5).
package httpclient

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/evolutionnn/abp-agent-protocol/agents/skills"
	"github.com/evolutionnn/abp-agent-protocol/baseline/httpconf"
	"github.com/evolutionnn/abp-agent-protocol/baseline/jsonrpc"
)

// DialFunc dials a raw TCP connection. TLS, if any, is layered on top.
type DialFunc func(ctx context.Context, network, addr string) (net.Conn, error)

// Config configures a Client.
type Config struct {
	// Proto is the HTTP version to speak.
	Proto httpconf.Proto
	// Addr is the server's host:port.
	Addr string
	// TLS is required for h2, must be nil for h2c, and is optional for h1.
	TLS *tls.Config
	// H1Pool is the HTTP/1.1 connection limit. 0 means the main baseline's
	// pool of 6; a negative value means unbounded (sensitivity runs only).
	H1Pool int
	// MaxIdle is the number of idle connections kept for an unbounded h1
	// pool. It must be at least the concurrency level. Default: 1024.
	MaxIdle int
	// Dial dials the raw TCP connection, for example through
	// internal/countconn to count bytes. Default: a plain net.Dialer.
	// Dials are counted either way (see Client.Dials).
	Dial DialFunc
}

// Client calls skills on an HTTP baseline server. It is safe for
// concurrent use.
type Client struct {
	cfg    Config
	tr     *http.Transport
	hc     *http.Client
	rpcURL string
	evURL  string
	nextID atomic.Int64
	dials  atomic.Int64
}

// New returns a client for cfg.
func New(cfg Config) (*Client, error) {
	switch {
	case cfg.Proto == httpconf.H2 && cfg.TLS == nil:
		return nil, errors.New("h2 needs TLS; use h2c for cleartext HTTP/2")
	case cfg.Proto == httpconf.H2C && cfg.TLS != nil:
		return nil, errors.New("h2c is cleartext; use h2 for HTTP/2 over TLS")
	case cfg.Proto != httpconf.H1 && cfg.Proto != httpconf.H2 && cfg.Proto != httpconf.H2C:
		return nil, fmt.Errorf("unknown protocol %q", cfg.Proto)
	}
	if cfg.H1Pool == 0 {
		cfg.H1Pool = httpconf.DefaultH1Pool
	}
	if cfg.MaxIdle == 0 {
		cfg.MaxIdle = 1024
	}
	c := &Client{cfg: cfg}

	dial := cfg.Dial
	if dial == nil {
		d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
		dial = d.DialContext
	}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			c.dials.Add(1)
			return dial(ctx, network, addr)
		},
		TLSClientConfig:    cfg.TLS,
		Protocols:          cfg.Proto.Protocols(),
		HTTP2:              httpconf.ClientHTTP2(),
		DisableCompression: true,
		IdleConnTimeout:    90 * time.Second,
	}
	if cfg.Proto == httpconf.H1 {
		if cfg.H1Pool > 0 {
			// Go keeps only 2 idle connections per host by default, which
			// would make the client reconnect constantly.
			tr.MaxConnsPerHost = cfg.H1Pool
			tr.MaxIdleConnsPerHost = cfg.H1Pool
		} else {
			tr.MaxIdleConnsPerHost = cfg.MaxIdle
		}
	}
	c.tr = tr
	c.hc = &http.Client{Transport: tr}

	scheme := "http"
	if cfg.TLS != nil {
		scheme = "https"
	}
	c.rpcURL = scheme + "://" + cfg.Addr + "/rpc"
	c.evURL = scheme + "://" + cfg.Addr + "/events"
	return c, nil
}

// Dials returns the number of TCP connections the client has opened. The
// harness fails a run if h2 used more than 1, or h1 more than its pool.
func (c *Client) Dials() int64 { return c.dials.Load() }

// Settings returns the values to record with a benchmark result.
func (c *Client) Settings() map[string]any {
	pool := c.cfg.H1Pool
	if pool < 0 {
		pool = 0 // unbounded
	}
	m := httpconf.Settings(c.cfg.Proto, pool)
	m["tls"] = c.cfg.TLS != nil
	return m
}

// Close closes idle connections.
func (c *Client) Close() { c.tr.CloseIdleConnections() }

// Warmup sends one small request, so that an h2 client has the server's
// SETTINGS before a burst starts. A burst that starts earlier can make the
// client dial extra connections (§4.5).
func (c *Client) Warmup(ctx context.Context) error {
	_, err := c.Call(ctx, "echo", skills.Params{Data: []byte("warmup")})
	return err
}

func (c *Client) newRequest(ctx context.Context, skill string, p skills.Params, accept string) (*http.Request, int64, error) {
	id := c.nextID.Add(1)
	body, err := json.Marshal(&jsonrpc.Request{
		JSONRPC: jsonrpc.Version,
		ID:      &id,
		Method:  jsonrpc.Method(skill),
		Params:  jsonrpc.FromSkillParams(p),
	})
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.rpcURL, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", accept)
	return req, id, nil
}

// Call runs a skill that sends a single update (echo, blob) and returns it.
// A *jsonrpc.Error reports an error from the server.
func (c *Client) Call(ctx context.Context, skill string, p skills.Params) (skills.Update, error) {
	req, id, err := c.newRequest(ctx, skill, p, "application/json")
	if err != nil {
		return skills.Update{}, err
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return skills.Update{}, err
	}
	defer resp.Body.Close()
	r, err := decodeResponse(resp)
	if err != nil {
		return skills.Update{}, err
	}
	if err := check(r, id); err != nil {
		return skills.Update{}, err
	}
	return r.Result.SkillUpdate(), nil
}

// Stream runs a skill and calls fn for each update, in order, as its SSE
// event arrives. It returns nil after the final update. If fn returns an
// error, Stream cancels the request and returns that error. Cancelling ctx
// cancels the task on the server: h1 closes the connection and h2 sends
// RST_STREAM.
func (c *Client) Stream(ctx context.Context, skill string, p skills.Params, fn func(skills.Update) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, id, err := c.newRequest(ctx, skill, p, "text/event-stream")
	if err != nil {
		return err
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if !isSSE(resp) {
		// The server answered before streaming, e.g. with an unknown
		// method error.
		r, err := decodeResponse(resp)
		if err != nil {
			return err
		}
		if err := check(r, id); err != nil {
			return err
		}
		return errors.New("server sent a JSON response to a streaming request")
	}
	sse := jsonrpc.NewSSEReader(resp.Body)
	for {
		data, err := sse.Next()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return io.ErrUnexpectedEOF
			}
			return err
		}
		var r jsonrpc.Response
		if err := json.Unmarshal(data, &r); err != nil {
			return fmt.Errorf("bad SSE event: %w", err)
		}
		if err := check(&r, id); err != nil {
			return err
		}
		u := r.Result.SkillUpdate()
		if err := fn(u); err != nil {
			return err
		}
		if u.Final {
			// Read the body to its end, so HTTP/1.1 can reuse the
			// connection. Closing it early makes the transport close the
			// connection and dial a new one for the next request.
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			return nil
		}
	}
}

// Subscribe opens GET /events and calls fn for every event until ctx is
// cancelled, fn returns an error, or the server ends the stream. ready, if
// not nil, is called once the subscription is live: every event the server
// publishes after that reaches fn.
func (c *Client) Subscribe(ctx context.Context, ready func(), fn func(jsonrpc.Event) error) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.evURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	resp, err := c.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !isSSE(resp) {
		return fmt.Errorf("GET /events: %s", resp.Status)
	}
	if ready != nil {
		ready()
	}
	sse := jsonrpc.NewSSEReader(resp.Body)
	for {
		data, err := sse.Next()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		var n jsonrpc.Notification
		if err := json.Unmarshal(data, &n); err != nil {
			return fmt.Errorf("bad SSE event: %w", err)
		}
		if n.Method != jsonrpc.EventMethod {
			continue
		}
		if err := fn(n.Params); err != nil {
			return err
		}
	}
}

func isSSE(resp *http.Response) bool {
	mt, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	return mt == "text/event-stream"
}

func decodeResponse(resp *http.Response) (*jsonrpc.Response, error) {
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("HTTP %s: %s", resp.Status, bytes.TrimSpace(b))
	}
	var r jsonrpc.Response
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, fmt.Errorf("bad JSON-RPC response: %w", err)
	}
	return &r, nil
}

func check(r *jsonrpc.Response, id int64) error {
	if r.Error != nil {
		return r.Error
	}
	if r.ID == nil || *r.ID != id {
		return fmt.Errorf("response id does not match request id %d", id)
	}
	if r.Result == nil {
		return errors.New("response has neither result nor error")
	}
	return nil
}
