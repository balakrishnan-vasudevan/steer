package pool

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"
)

// statusClientClosed is what steer records when the client hangs up before
// getting an answer. It isn't a real HTTP status (the client never sees it);
// 499 is nginx's convention for "client closed request".
const statusClientClosed = 499

// failureKey is the context key serve uses to find out whether a proxy
// attempt failed. An unexported type means no other package can collide with it.
type failureKey struct{}

// ServeHTTP forwards a request to a healthy backend. If the backend can't be
// reached, it's taken out of rotation and, when that's safe, the request is
// retried on another one.
func (p *Pool) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rec := &statusRecorder{ResponseWriter: w}
	tried := map[*Backend]bool{}
	var last *Backend

	// However the request ends, count it and log it exactly once.
	defer func() {
		code := rec.status
		if code == 0 {
			// Every other way out writes a response, so nothing written
			// means the client went away first.
			code = statusClientClosed
		}
		elapsed := time.Since(start)
		p.metrics.requests.WithLabelValues(strconv.Itoa(code)).Inc()
		p.metrics.duration.Observe(elapsed.Seconds())

		backend := ""
		if last != nil {
			backend = last.URL.String()
		}
		slog.Info("request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", code,
			"backend", backend,
			"attempts", len(tried),
			"duration_ms", float64(elapsed.Microseconds())/1000,
		)
	}()

	for {
		b := p.Next(tried)
		if b == nil {
			http.Error(rec, "no healthy backends", http.StatusServiceUnavailable)
			return
		}
		tried[b] = true
		last = b

		slog.Debug("picked backend", "path", r.URL.Path, "backend", b.URL.String(), "in_flight", b.Active())
		err := b.serve(rec, r, p.metrics)
		if err == nil {
			return
		}

		// If the client hung up, the backend did nothing wrong. Don't take a
		// healthy backend out of rotation because someone closed a tab.
		if r.Context().Err() != nil {
			return
		}

		retry := retryable(r)
		slog.Warn("backend attempt failed",
			"method", r.Method,
			"path", r.URL.Path,
			"backend", b.URL.String(),
			"error", err.Error(),
			"will_retry", retry,
		)
		b.SetAlive(false, "request failed")

		if !retry {
			http.Error(rec, "bad gateway", http.StatusBadGateway)
			return
		}
	}
}

// retryable reports whether a request can safely be sent a second time.
// The backend may have received and acted on the first attempt before the
// connection failed, so only methods with no side effects qualify. A request
// with a body is out too: the first attempt has already consumed it.
func retryable(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return r.ContentLength == 0
	}
	return false
}

// serve forwards one request to b, counting it as in flight while it runs,
// records the attempt in m, and returns the error if it failed.
//
// The decrement is deferred so it happens however the call ends, including
// the panic net/http uses to abort a response. A count that only ever went
// up would make the backend look permanently busy.
func (b *Backend) serve(w *statusRecorder, r *http.Request, m *metrics) (err error) {
	b.active.Add(1)
	defer b.active.Add(-1)

	start := time.Now()
	ctx := context.WithValue(r.Context(), failureKey{}, &err)
	b.Proxy.ServeHTTP(w, r.WithContext(ctx))

	// A failed attempt writes nothing (see recordFailure), so w.status is
	// only set if this backend answered.
	var code string
	switch {
	case err == nil:
		code = strconv.Itoa(w.status)
	case r.Context().Err() != nil:
		code = "canceled" // the client hung up: not the backend's fault
	default:
		code = "error"
	}
	backend := b.URL.String()
	m.attempts.WithLabelValues(backend, code).Inc()
	m.attemptDuration.WithLabelValues(backend).Observe(time.Since(start).Seconds())
	return err
}
