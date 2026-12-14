// steer is our load balancer. Phase 7: fixes for the ways it broke when I
// broke it on purpose. Backends whose real requests fail are ejected for a
// while, longer each time; retries are capped as a share of traffic; a
// backend that has just come back starts with a small share; idle
// connections to backends are kept for reuse instead of closed; and each
// backend can be given a cap on requests in flight, past which steer turns
// requests away instead of piling them onto an overloaded backend.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/balakrishnan-vasudevan/steer/internal/pool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func main() {
	listen := flag.String("listen", ":8080", "address the LB listens on")
	backends := flag.String("backends", "http://localhost:8081",
		"comma-separated backend URLs, e.g. http://localhost:8081,http://localhost:8082")
	strategy := flag.String("strategy", string(pool.RoundRobin),
		"how to pick a backend: round-robin or least-conn")
	healthPath := flag.String("health-path", "/healthz", "path to poll on each backend")
	healthInterval := flag.Duration("health-interval", 2*time.Second, "time between health checks")
	healthTimeout := flag.Duration("health-timeout", time.Second, "how long a health check may take")
	metricsListen := flag.String("metrics-listen", ":2112", "address to serve /metrics on")
	logFormat := flag.String("log-format", "text", "log format: text or json")
	logLevel := flag.String("log-level", "info", "minimum log level: debug, info, warn or error")
	latencyBuckets := flag.String("latency-buckets", "",
		"latency histogram bucket boundaries, e.g. 1ms,5ms,250ms,300ms,1s (default: Prometheus's 5ms to 10s)")

	// Timeouts. 0 means no limit for every one of them.
	connectTimeout := flag.Duration("connect-timeout", pool.DefaultConnectTimeout,
		"how long to wait for a backend to accept a connection")
	backendTimeout := flag.Duration("backend-timeout", pool.DefaultBackendTimeout,
		"how long to wait for a backend to start answering, per attempt")
	requestTimeout := flag.Duration("request-timeout", pool.DefaultRequestTimeout,
		"how long a whole request may take, retries and response included")
	readHeaderTimeout := flag.Duration("read-header-timeout", 10*time.Second,
		"how long a client may take to send its request headers")
	idleTimeout := flag.Duration("idle-timeout", 60*time.Second,
		"how long a client's kept-alive connection may sit idle")
	shutdownTimeout := flag.Duration("shutdown-timeout", 20*time.Second,
		"on SIGTERM or Ctrl-C, how long to wait for requests in flight before cutting them off")

	// Phase 7.
	maxIdle := flag.Int("max-idle-per-backend", pool.DefaultMaxIdlePerBackend,
		"idle connections to keep open to each backend, ready for reuse (Go's default is 2)")
	eject5xx := flag.Int("eject-5xx", pool.DefaultEject5xx,
		"eject a backend after this many answers of 500 or more in a row (0: never for 5xx)")
	ejectTime := flag.Duration("eject-time", pool.DefaultEjectTime,
		"how long a backend's first ejection lasts; each one after it in a row lasts twice as long, up to 5m (0: no ejection, a failed request marks the backend down as in phase 6)")
	maxEjectPercent := flag.Int("max-eject-percent", pool.DefaultMaxEjectPercent,
		"most backends that can be ejected at once, as a percentage (at least one can always be)")
	retryBudget := flag.Float64("retry-budget", pool.DefaultRetryBudget,
		"retries can add at most this share to the traffic, e.g. 0.2 for 20% (0: no limit)")
	slowStart := flag.Duration("slow-start", 0,
		"ramp a backend that has just come back from a tenth of its share to all of it over this long (0: off)")
	maxInFlight := flag.Int("max-in-flight", 0,
		"most requests to send each backend at once; when every backend is at it, answer 503 straight away (0: no cap)")
	flag.Parse()

	if err := setupLogging(*logFormat, *logLevel); err != nil {
		fatal("bad logging flags", err)
	}
	for name, d := range map[string]time.Duration{
		"read-header-timeout": *readHeaderTimeout,
		"idle-timeout":        *idleTimeout,
		"shutdown-timeout":    *shutdownTimeout,
	} {
		if d < 0 {
			fatal("bad timeout flags", fmt.Errorf("-%s %s can't be negative (use 0 for no limit)", name, d))
		}
	}

	opts := []pool.Option{
		pool.WithConnectTimeout(*connectTimeout),
		pool.WithBackendTimeout(*backendTimeout),
		pool.WithRequestTimeout(*requestTimeout),
		pool.WithMaxIdlePerBackend(*maxIdle),
		pool.WithEjection(*eject5xx, *ejectTime, *maxEjectPercent),
		pool.WithRetryBudget(*retryBudget),
		pool.WithSlowStart(*slowStart),
		pool.WithMaxInFlight(*maxInFlight),
	}
	buckets, err := pool.ParseBuckets(*latencyBuckets)
	if err != nil {
		fatal("bad -latency-buckets", err)
	}
	if buckets != nil {
		opts = append(opts, pool.WithLatencyBuckets(buckets))
	}

	p, err := pool.New(strings.Split(*backends, ","), pool.Strategy(*strategy), opts...)
	if err != nil {
		fatal("bad pool flags", err)
	}

	// A drain shorter than the request timeout can cut off requests that
	// were going to finish in time. Not an error, but worth knowing.
	if *shutdownTimeout > 0 && (*requestTimeout == 0 || *requestTimeout > *shutdownTimeout) {
		slog.Warn("requests may outlast the shutdown timeout and be cut off on shutdown",
			"request_timeout", requestTimeout.String(), "shutdown_timeout", shutdownTimeout.String())
	}

	// A registry of our own, rather than Prometheus's global one, so /metrics
	// shows exactly what we put in it: steer's metrics, plus the standard Go
	// runtime and process ones (goroutines, memory, CPU, open files).
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	if err := p.Register(reg); err != nil {
		fatal("registering metrics", err)
	}

	// ctx is cancelled by Ctrl-C (SIGINT) or SIGTERM, which is how
	// Kubernetes, systemd and docker stop a process. Once it fires, signals
	// go back to their default behavior, so a second Ctrl-C kills steer
	// straight away instead of waiting for the drain.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)

	// /metrics gets its own port. On the main port every path is forwarded
	// to a backend, so steer can't claim any path there for itself. It stays
	// up while steer drains, so you can watch requests in flight go to zero.
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	metricsSrv := newServer(mux, *readHeaderTimeout, *idleTimeout)
	metricsSrv.Addr = *metricsListen
	go func() {
		slog.Info("metrics listening", "addr", *metricsListen)
		if err := metricsSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			fatal("metrics server stopped", err)
		}
	}()

	go p.HealthCheck(ctx, *healthPath, *healthInterval, *healthTimeout)

	// Listening separately from serving means a port that's already taken
	// is reported before steer claims to be listening.
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		fatal("can't listen", err)
	}
	for _, b := range p.Backends() {
		slog.Info("backend", "url", b.URL.String())
	}
	slog.Info("steer listening", "addr", *listen, "strategy", *strategy)

	err = run(ctx, newServer(p, *readHeaderTimeout, *idleTimeout), ln, *shutdownTimeout)
	metricsSrv.Close()
	if err != nil {
		fatal("steer stopped", err)
	}
	slog.Info("steer stopped cleanly")
}

// setupLogging makes every slog call in the program write in the chosen
// format, dropping anything below the chosen level.
func setupLogging(format, level string) error {
	var lvl slog.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		return err
	}
	opts := &slog.HandlerOptions{Level: lvl}

	var h slog.Handler
	switch format {
	case "text":
		h = slog.NewTextHandler(os.Stderr, opts)
	case "json":
		h = slog.NewJSONHandler(os.Stderr, opts)
	default:
		return fmt.Errorf("unknown -log-format %q (want text or json)", format)
	}
	slog.SetDefault(slog.New(h))
	return nil
}

// fatal logs err and exits. slog has no Fatal, unlike the old log package.
func fatal(msg string, err error) {
	slog.Error(msg, "error", err)
	os.Exit(1)
}
