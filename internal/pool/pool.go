// Package pool holds the set of backends steer can route to, keeps track of
// which ones are healthy, and decides which one gets the next request.
package pool

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync"
	"sync/atomic"
	"time"
)

// Backend is one upstream server, plus the proxy that forwards to it.
type Backend struct {
	URL   *url.URL
	Proxy *httputil.ReverseProxy

	// alive is read by every request and written by the health checker,
	// often at the same moment, so it has to be atomic.
	alive atomic.Bool

	// active counts requests this backend is handling right now. Every
	// request changes it on the way in and out, so it's atomic too.
	active atomic.Int64

	// What real requests say about this backend (see eject.go). Times are
	// Unix nanoseconds; zero means never.
	ejectedUntil   atomic.Int64 // out of rotation until then
	ejections      atomic.Int32 // ejections in a row, without a good answer in between
	consecutive5xx atomic.Int32 // answers of 500 or more in a row

	upSince atomic.Int64 // when a health check last put it back, for slow start
}

// Active reports how many requests this backend is handling right now.
func (b *Backend) Active() int64 {
	return b.active.Load()
}

// IsAlive reports whether this backend is currently in rotation.
func (b *Backend) IsAlive() bool {
	return b.alive.Load()
}

// SetAlive puts the backend in or out of rotation, and logs when that changes.
func (b *Backend) SetAlive(alive bool, reason string) {
	// Swap returns the previous value, so two goroutines reporting the same
	// failure produce one log line, not two.
	if b.alive.Swap(alive) == alive {
		return
	}
	if alive {
		b.upSince.Store(time.Now().UnixNano())
		slog.Info("backend up", "backend", b.URL.String(), "reason", reason)
		return
	}
	slog.Warn("backend down", "backend", b.URL.String(), "reason", reason)
}

// Strategy is how the pool picks a backend for each request.
type Strategy string

const (
	// RoundRobin takes the backends in turn, regardless of how busy they are.
	RoundRobin Strategy = "round-robin"
	// LeastConnections picks the backend with the fewest requests in flight.
	LeastConnections Strategy = "least-conn"
)

// Pool is a fixed list of backends, skipping any that are down. It is safe
// to use from many goroutines at once.
type Pool struct {
	backends []*Backend
	strategy Strategy
	next     atomic.Uint64 // how many picks have been made so far
	metrics  *metrics
	cfg      config
	retries  *retryBudget // nil means no limit
	ejectMu  sync.Mutex   // held while deciding whether to eject a backend
}

// New builds a pool from backend URLs like "http://localhost:8081".
// Backends start out alive; the health checker corrects that within one check.
// Options, like WithLatencyBuckets or WithBackendTimeout, are optional
// settings; leave them out to get the defaults.
func New(rawURLs []string, strategy Strategy, opts ...Option) (*Pool, error) {
	if len(rawURLs) == 0 {
		return nil, errors.New("pool needs at least one backend")
	}
	if strategy != RoundRobin && strategy != LeastConnections {
		return nil, fmt.Errorf("unknown strategy %q (want %q or %q)", strategy, RoundRobin, LeastConnections)
	}

	cfg := defaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	if err := cfg.check(); err != nil {
		return nil, err
	}

	p := &Pool{
		strategy: strategy,
		metrics:  newMetrics(cfg.buckets),
		cfg:      cfg,
		retries:  newRetryBudget(cfg.retryBudget),
	}
	var urls []*url.URL
	for _, raw := range rawURLs {
		u, err := url.Parse(raw)
		if err != nil {
			return nil, fmt.Errorf("bad backend URL %q: %w", raw, err)
		}
		if u.Scheme == "" || u.Host == "" {
			return nil, fmt.Errorf("backend URL %q needs a scheme and host, e.g. http://localhost:8081", raw)
		}
		urls = append(urls, u)
	}

	transport := newTransport(cfg, urls, p.metrics)
	for _, u := range urls {
		proxy := httputil.NewSingleHostReverseProxy(u)
		proxy.Transport = transport
		proxy.ErrorHandler = recordFailure

		b := &Backend{URL: u, Proxy: proxy}
		b.alive.Store(true)
		p.backends = append(p.backends, b)
	}
	return p, nil
}

// Next returns the backend that should handle the next request, ignoring any
// in tried, or nil if no backend is available.
func (p *Pool) Next(tried map[*Backend]bool) *Backend {
	// Take one snapshot of who's available and pick from it. Counting and
	// then scanning separately could disagree if a backend changes state in
	// between, and skipping forward from a dead backend would hand its whole
	// share to whichever backend happens to come after it.
	now := time.Now().UnixNano()
	available := make([]*Backend, 0, len(p.backends))
	weights := make([]float64, 0, len(p.backends))
	slowStarting := false
	for _, b := range p.backends {
		if b.IsAlive() && !b.ejectedAt(now) && !tried[b] && !p.full(b) {
			w := p.weight(b, now)
			available = append(available, b)
			weights = append(weights, w)
			slowStarting = slowStarting || w < 1
		}
	}
	if len(available) == 0 {
		return nil
	}

	n := p.next.Add(1) - 1
	if p.strategy == RoundRobin {
		if slowStarting {
			return weightedPick(available, weights)
		}
		return available[n%uint64(len(available))]
	}

	// Least connections: the backends with the fewest requests in flight,
	// counting the one about to be sent. A backend in slow start counts as
	// busier than it is: at a weight of 0.1, one request in flight counts
	// as ten. Read each count once, because they change while we look.
	scores := make([]float64, len(available))
	best := -1.0
	for i, b := range available {
		scores[i] = float64(b.Active()+1) / weights[i]
		if best < 0 || scores[i] < best {
			best = scores[i]
		}
	}

	// Several backends are often tied (all idle, say). Take turns among the
	// tied ones. Just picking the first would hand every tie to whichever
	// backend comes first in the list.
	tied := make([]*Backend, 0, len(available))
	for i, b := range available {
		if scores[i] == best {
			tied = append(tied, b)
		}
	}
	return tied[n%uint64(len(tied))]
}

// full reports whether b is at its cap of requests in flight.
func (p *Pool) full(b *Backend) bool {
	return p.cfg.maxInFlight > 0 && b.Active() >= int64(p.cfg.maxInFlight)
}

// anyInRotation reports whether any backend is up and not ejected, busy or not.
func (p *Pool) anyInRotation() bool {
	for _, b := range p.backends {
		if b.InRotation() {
			return true
		}
	}
	return false
}

// Backends returns the backends in the pool, in the order they were given.
func (p *Pool) Backends() []*Backend {
	return p.backends
}

// newTransport is the HTTP client side of steer: it opens and reuses the
// connections to backends. It starts as a copy of Go's default transport,
// which is what ReverseProxy used up to phase 5, with two timeouts that
// default doesn't have. One transport is shared by every backend; it keeps
// a separate set of idle connections for each one.
func newTransport(cfg config, urls []*url.URL, m *metrics) *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	dialer := &net.Dialer{
		Timeout:   cfg.connectTimeout, // Go's default is 30s
		KeepAlive: 30 * time.Second,   // same as Go's default
	}

	// Count every new connection to each backend. A connection that's
	// reused isn't dialled again, so this counts how often reuse didn't
	// happen. The transport dials "host:port", so map that back to the
	// backend's URL, to label it the same way as the other metrics.
	names := map[string]string{}
	for _, u := range urls {
		names[dialAddr(u)] = u.String()
	}
	t.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		name, ok := names[addr]
		if !ok {
			name = addr
		}
		m.connections.WithLabelValues(name).Inc()
		return dialer.DialContext(ctx, network, addr)
	}
	t.ResponseHeaderTimeout = cfg.backendTimeout // Go's default is no limit

	// Go keeps at most 2 idle connections per backend (and 100 in all).
	// When more than 2 requests to a backend finish at about the same time,
	// the extra connections are closed, and the next burst has to open new
	// ones.
	t.MaxIdleConnsPerHost = cfg.maxIdlePerBackend
	t.MaxIdleConns = cfg.maxIdlePerBackend * len(urls)
	return t
}

// dialAddr is the address the transport dials for u: its host and port,
// with the scheme's default port if the URL doesn't give one.
func dialAddr(u *url.URL) string {
	port := u.Port()
	if port == "" {
		port = "80"
		if u.Scheme == "https" {
			port = "443"
		}
	}
	return net.JoinHostPort(u.Hostname(), port)
}

// recordFailure replaces ReverseProxy's default error handler, which would
// immediately send the client a 502. Writing nothing here leaves the response
// untouched, so ServeHTTP can still try another backend.
func recordFailure(w http.ResponseWriter, r *http.Request, err error) {
	if failed, ok := r.Context().Value(failureKey{}).(*error); ok {
		*failed = err
		return
	}
	http.Error(w, "bad gateway", http.StatusBadGateway)
}
