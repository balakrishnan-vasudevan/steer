// steer is our load balancer. Phase 5: Prometheus metrics and structured
// logs, so you can see what it's doing without reading every log line.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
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
	flag.Parse()

	if err := setupLogging(*logFormat, *logLevel); err != nil {
		fatal("bad logging flags", err)
	}

	var opts []pool.Option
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

	// /metrics gets its own port. On the main port every path is forwarded
	// to a backend, so steer can't claim any path there for itself.
	go func() {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
		slog.Info("metrics listening", "addr", *metricsListen)
		fatal("metrics server stopped", http.ListenAndServe(*metricsListen, mux))
	}()

	go p.HealthCheck(context.Background(), *healthPath, *healthInterval, *healthTimeout)

	for _, b := range p.Backends() {
		slog.Info("backend", "url", b.URL.String())
	}
	slog.Info("steer listening", "addr", *listen, "strategy", *strategy)
	fatal("steer stopped", http.ListenAndServe(*listen, p))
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
