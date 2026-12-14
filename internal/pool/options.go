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

// Defaults for the phase 7 settings, each a fix for a way steer broke.
const (
	// Go keeps 2 idle connections per backend. Under real, bursty traffic
	// that means opening a new connection every few requests.
	DefaultMaxIdlePerBackend = 100

	// Like Envoy's outlier detection: 5 errors in a row, then out for a
	// while, doubling each time it happens again.
	DefaultEject5xx        = 5
	DefaultEjectTime       = 5 * time.Second
	DefaultMaxEjectPercent = 50
	maxEjectTime           = 5 * time.Minute

	// Retries may add at most this much to the load (0.2 = 20%), like
	// Envoy's and Finagle's retry budgets.
	DefaultRetryBudget = 0.2
)

// Option is an optional setting for New.
type Option func(*config)

type config struct {
	buckets        []float64 // latency histogram bucket boundaries, in seconds
	connectTimeout time.Duration
	backendTimeout time.Duration
	requestTimeout time.Duration

	maxIdlePerBackend int
	eject5xx          int
	ejectTime         time.Duration
	maxEjectPercent   int
	retryBudget       float64
	slowStart         time.Duration
	maxInFlight       int
}

func defaultConfig() config {
	return config{
		buckets:           prometheus.DefBuckets,
		connectTimeout:    DefaultConnectTimeout,
		backendTimeout:    DefaultBackendTimeout,
		requestTimeout:    DefaultRequestTimeout,
		maxIdlePerBackend: DefaultMaxIdlePerBackend,
		eject5xx:          DefaultEject5xx,
		ejectTime:         DefaultEjectTime,
		maxEjectPercent:   DefaultMaxEjectPercent,
		retryBudget:       DefaultRetryBudget,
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

// WithMaxIdlePerBackend sets how many idle connections steer keeps open to
// each backend, ready for the next request. Go's default is 2: under bursty
// traffic, every request above that opens a new connection, and closing it
// again leaves a socket in TIME_WAIT for a while.
func WithMaxIdlePerBackend(n int) Option {
	return func(c *config) { c.maxIdlePerBackend = n }
}

// WithEjection sets passive outlier detection. A backend is ejected (taken
// out of rotation, whatever its health checks say) when a request to it
// can't connect or times out, or after consecutive5xx answers of 500 or more
// in a row. The first ejection lasts ejectTime, and each one after that,
// without a success in between, lasts twice as long as the last, up to five
// minutes. At most maxPercent of the backends can be ejected at once (but
// always at least one), so a problem everywhere can't empty the pool.
//
// An ejectTime of 0 turns ejection off: a failed request marks the backend
// down until health checks bring it back, as in phase 6. A consecutive5xx
// of 0 means 5xx answers never eject.
func WithEjection(consecutive5xx int, ejectTime time.Duration, maxPercent int) Option {
	return func(c *config) {
		c.eject5xx, c.ejectTime, c.maxEjectPercent = consecutive5xx, ejectTime, maxPercent
	}
}

// WithRetryBudget caps retries as a share of requests: 0.2 means retries
// can add at most 20% to the load on the backends. When a backend is slow
// because it's overloaded, retrying every timed-out request piles more work
// onto the other backends, which are often just as busy. 0 means no limit.
func WithRetryBudget(share float64) Option {
	return func(c *config) { c.retryBudget = share }
}

// WithSlowStart ramps up the share of traffic a backend gets after it comes
// back (a health check brings it back, or an ejection ends), from a tenth to
// all of it over d. A process that has just started is often slower until
// its caches are warm, and round robin would otherwise hand it a full share
// straight away. 0 turns it off.
func WithSlowStart(d time.Duration) Option {
	return func(c *config) { c.slowStart = d }
}

// WithMaxInFlight caps how many requests steer sends each backend at once.
// A backend at its cap is skipped, and when every backend is at its cap the
// client gets a 503 straight away. That's better than it sounds: an
// overloaded backend queues the extra requests, and when they wait longer
// than the backend timeout, steer gives up on them while the backend still
// does the work. Turning them away at steer keeps the backends' queues
// short, so the requests they do take are answered in time. 0 means no cap.
//
// The cap is checked when a backend is picked, so a burst of requests picked
// at the same moment can take a backend slightly over it.
func WithMaxInFlight(n int) Option {
	return func(c *config) { c.maxInFlight = n }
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
	switch {
	case c.maxIdlePerBackend < 1:
		return fmt.Errorf("max idle connections per backend must be at least 1")
	case c.eject5xx < 0:
		return fmt.Errorf("5xx count before ejecting can't be negative (use 0 to never eject for 5xx)")
	case c.ejectTime < 0:
		return fmt.Errorf("eject time %s can't be negative (use 0 to turn ejection off)", c.ejectTime)
	case c.maxEjectPercent < 0 || c.maxEjectPercent > 100:
		return fmt.Errorf("max ejected percent %d must be between 0 and 100", c.maxEjectPercent)
	case c.retryBudget < 0:
		return fmt.Errorf("retry budget %g can't be negative (use 0 for no limit)", c.retryBudget)
	case c.slowStart < 0:
		return fmt.Errorf("slow start %s can't be negative (use 0 to turn it off)", c.slowStart)
	case c.maxInFlight < 0:
		return fmt.Errorf("max in flight %d can't be negative (use 0 for no cap)", c.maxInFlight)
	}
	return nil
}
