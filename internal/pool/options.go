package pool

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Defaults for the three timeouts. Go's own defaults, which steer used up to
// phase 5, are 30 seconds to connect and no limit at all on anything else: a
// backend that accepts a connection and never answers holds the request for
// as long as the client is willing to wait.
const (
	DefaultConnectTimeout = 5 * time.Second
	DefaultBackendTimeout = 10 * time.Second
	DefaultRequestTimeout = 15 * time.Second
)

// Option is an optional setting for New.
type Option func(*config)

type config struct {
	buckets        []float64 // latency histogram bucket boundaries, in seconds
	connectTimeout time.Duration
	backendTimeout time.Duration
	requestTimeout time.Duration
}

func defaultConfig() config {
	return config{
		buckets:        prometheus.DefBuckets,
		connectTimeout: DefaultConnectTimeout,
		backendTimeout: DefaultBackendTimeout,
		requestTimeout: DefaultRequestTimeout,
	}
}

// WithLatencyBuckets sets the upper boundaries of the latency histogram
// buckets, in seconds. The default is Prometheus's DefBuckets, which run
// from 5ms to 10s.
//
// The boundaries matter: a histogram only knows how many requests fell in
// each bucket, so any percentile Prometheus calculates from it is a guess
// somewhere inside one bucket. Put boundaries close to the latencies you
// care about.
func WithLatencyBuckets(seconds []float64) Option {
	return func(c *config) { c.buckets = seconds }
}

// WithConnectTimeout limits how long steer waits for a backend to accept a
// TCP connection. It matters when packets to a backend vanish (a machine that
// lost power, a firewall that drops instead of rejecting), because then
// nothing ever says no. Zero means no limit of steer's own; the operating
// system still gives up eventually, after a minute or two.
func WithConnectTimeout(d time.Duration) Option {
	return func(c *config) { c.connectTimeout = d }
}

// WithBackendTimeout limits how long steer waits, after sending a request,
// for a backend to start answering (the status line and headers). Once the
// answer starts, this timeout no longer applies. A backend that runs out of
// time is treated like one that's down: taken out of rotation, and the
// request is retried elsewhere if that's safe. Zero means no limit.
func WithBackendTimeout(d time.Duration) Option {
	return func(c *config) { c.backendTimeout = d }
}

// WithRequestTimeout limits the whole request: every attempt, every retry,
// and copying the answer back to the client. It's the client's total budget,
// so a backend that starts answering and then stalls can't hold a request
// forever either. Zero means no limit.
func WithRequestTimeout(d time.Duration) Option {
	return func(c *config) { c.requestTimeout = d }
}

func (c config) check() error {
	if err := checkBuckets(c.buckets); err != nil {
		return err
	}
	for _, t := range []struct {
		name string
		d    time.Duration
	}{
		{"connect", c.connectTimeout},
		{"backend", c.backendTimeout},
		{"request", c.requestTimeout},
	} {
		if t.d < 0 {
			return fmt.Errorf("%s timeout %s can't be negative (use 0 for no limit)", t.name, t.d)
		}
	}
	return nil
}
