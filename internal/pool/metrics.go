package pool

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// Option is an optional setting for New.
type Option func(*config)

type config struct {
	buckets []float64 // latency histogram bucket boundaries, in seconds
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

// ParseBuckets turns a list like "5ms,250ms,1s" into bucket boundaries in
// seconds. An empty string means "use the defaults" and returns nil.
func ParseBuckets(s string) ([]float64, error) {
	if s == "" {
		return nil, nil
	}
	var out []float64
	for _, part := range strings.Split(s, ",") {
		d, err := time.ParseDuration(strings.TrimSpace(part))
		if err != nil {
			return nil, fmt.Errorf("bad bucket %q: %w", part, err)
		}
		out = append(out, d.Seconds())
	}
	return out, nil
}

// checkBuckets catches boundaries Prometheus would reject, so steer can
// report a clear error instead of crashing at startup.
func checkBuckets(b []float64) error {
	if len(b) == 0 {
		return fmt.Errorf("need at least one latency bucket")
	}
	for i, v := range b {
		if v <= 0 {
			return fmt.Errorf("latency bucket %gs must be above zero", v)
		}
		if i > 0 && v <= b[i-1] {
			return fmt.Errorf("latency buckets must go up: %gs comes after %gs", v, b[i-1])
		}
	}
	return nil
}

// metrics holds the Prometheus metrics for one pool. They're created along
// with the pool, so ServeHTTP can always update them, and only exposed once
// Register is called.
type metrics struct {
	// What clients saw: one count and one duration per request, however
	// many backends it took.
	requests *prometheus.CounterVec
	duration prometheus.Histogram

	// What each backend did: one count and one duration per attempt.
	// A request that was retried shows up once per backend it tried.
	attempts        *prometheus.CounterVec
	attemptDuration *prometheus.HistogramVec
}

func newMetrics(buckets []float64) *metrics {
	return &metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "steer_requests_total",
			Help: "Requests steer answered, by the status code the client got.",
		}, []string{"code"}),

		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "steer_request_duration_seconds",
			Help:    "How long clients waited, including any retries.",
			Buckets: buckets,
		}),

		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "steer_backend_requests_total",
			Help: `Attempts sent to each backend, by status code, "error" if the backend couldn't be reached, or "canceled" if the client hung up.`,
		}, []string{"backend", "code"}),

		attemptDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "steer_backend_request_duration_seconds",
			Help:    "How long each attempt took, per backend.",
			Buckets: buckets,
		}, []string{"backend"}),
	}
}

// Register exposes the pool's metrics through reg. The two per-backend
// gauges aren't stored anywhere: they read the backend's current state
// each time Prometheus scrapes.
func (p *Pool) Register(reg prometheus.Registerer) error {
	collectors := []prometheus.Collector{
		p.metrics.requests,
		p.metrics.duration,
		p.metrics.attempts,
		p.metrics.attemptDuration,
	}
	for _, b := range p.backends {
		labels := prometheus.Labels{"backend": b.URL.String()}
		collectors = append(collectors,
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "steer_backend_up",
				Help:        "1 if the backend is in rotation, 0 if not.",
				ConstLabels: labels,
			}, func() float64 {
				if b.IsAlive() {
					return 1
				}
				return 0
			}),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "steer_backend_in_flight",
				Help:        "Requests the backend is handling right now.",
				ConstLabels: labels,
			}, func() float64 {
				return float64(b.Active())
			}),
		)
	}

	for _, c := range collectors {
		if err := reg.Register(c); err != nil {
			return err
		}
	}
	return nil
}

// statusRecorder passes everything through to the real ResponseWriter, and
// remembers the status code on the way, so steer can count and log it.
type statusRecorder struct {
	http.ResponseWriter
	status int // 0 until something is written
}

func (s *statusRecorder) WriteHeader(code int) {
	// 1xx codes are interim responses (like 103 Early Hints), followed later
	// by the real one. Only the first final code counts.
	if s.status == 0 && code >= 200 {
		s.status = code
	}
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	// Writing a body without calling WriteHeader means 200, same as net/http.
	if s.status == 0 {
		s.status = http.StatusOK
	}
	return s.ResponseWriter.Write(b)
}

// Unwrap gives net/http access to the real ResponseWriter underneath, so
// ReverseProxy can still flush streaming responses and upgrade connections
// (websockets) through the wrapper.
func (s *statusRecorder) Unwrap() http.ResponseWriter {
	return s.ResponseWriter
}
