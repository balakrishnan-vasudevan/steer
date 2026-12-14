package pool

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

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

	// Responses cut off partway through, after steer had started sending them.
	aborted prometheus.Counter

	// Phase 7: what the fixes for each way steer broke are doing.
	connections *prometheus.CounterVec // new connections opened to each backend
	ejections   *prometheus.CounterVec
	retries     *prometheus.CounterVec // retries sent, and retries the budget refused
	shed        prometheus.Counter     // requests turned away because every backend was at its cap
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
			Help: `Attempts sent to each backend, by status code, or by what went wrong: "error" (couldn't connect, or the connection broke before an answer), "timeout", "canceled" (the client hung up) or "aborted" (the answer broke off partway).`,
		}, []string{"backend", "code"}),

		attemptDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "steer_backend_request_duration_seconds",
			Help:    "How long each attempt took, per backend.",
			Buckets: buckets,
		}, []string{"backend"}),

		connections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "steer_backend_connections_opened_total",
			Help: "New connections steer opened to each backend. Every request that couldn't reuse an idle connection opened one.",
		}, []string{"backend"}),

		ejections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "steer_backend_ejections_total",
			Help: "Times each backend was ejected: taken out of rotation for a while because real requests to it failed, whatever its health checks said.",
		}, []string{"backend"}),

		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "steer_retries_total",
			Help: `Retries after a failed attempt: "sent", or "denied" because retries had used up their share of the traffic (the retry budget).`,
		}, []string{"result"}),

		shed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "steer_requests_shed_total",
			Help: "Requests answered with a 503 straight away because every backend in rotation had as many requests in flight as -max-in-flight allows.",
		}),

		aborted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "steer_requests_aborted_total",
			Help: "Responses steer cut off partway through, because the backend stopped or the request ran out of time. Depending on how much had left steer, the client saw a status code and part of the body, or just a closed connection. These are also counted in steer_requests_total, under the status code steer had started to send.",
		}),
	}
}

// Register exposes the pool's metrics through reg. The per-backend gauges
// aren't stored anywhere: they read the backend's current state each time
// Prometheus scrapes.
func (p *Pool) Register(reg prometheus.Registerer) error {
	collectors := []prometheus.Collector{
		p.metrics.requests,
		p.metrics.duration,
		p.metrics.attempts,
		p.metrics.attemptDuration,
		p.metrics.aborted,
		p.metrics.connections,
		p.metrics.ejections,
		p.metrics.retries,
		p.metrics.shed,
	}
	for _, b := range p.backends {
		labels := prometheus.Labels{"backend": b.URL.String()}
		collectors = append(collectors,
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "steer_backend_up",
				Help:        "1 if health checks say the backend is up, 0 if not. It's only in rotation if it's up and not ejected.",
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
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "steer_backend_ejected",
				Help:        "1 if the backend is ejected right now, 0 if not.",
				ConstLabels: labels,
			}, func() float64 {
				if b.Ejected() {
					return 1
				}
				return 0
			}),
			prometheus.NewGaugeFunc(prometheus.GaugeOpts{
				Name:        "steer_backend_weight",
				Help:        "The backend's share of traffic compared with one that has been up a while: 1, or less during slow start.",
				ConstLabels: labels,
			}, func() float64 {
				return p.weight(b, time.Now().UnixNano())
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
