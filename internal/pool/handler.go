package pool

import (
	"context"
	"errors"
	"log/slog"
	"net"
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
// reached or doesn't answer in time, it's ejected (taken out of rotation for
// a while) and, when that's safe and the retry budget allows, the request is
// retried on another one.
func (p *Pool) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	p.retries.request()

	// client is cancelled if the client hangs up. r's context gets steer's
	// own deadline on top, so there are two ways a request can be cut short,
	// and steer needs to tell them apart.
	client := r.Context()
	if p.cfg.requestTimeout > 0 {
		ctx, cancel := context.WithTimeout(client, p.cfg.requestTimeout)
		defer cancel()
		r = r.WithContext(ctx)
	}

	rec := &statusRecorder{ResponseWriter: w}
	tried := map[*Backend]bool{}
	var last *Backend
	finished := false

	// However the request ends, count it and log it exactly once.
	defer func() {
		code := rec.status
		if code == 0 {
			// Every other way out writes a response, so nothing written
			// means the client went away first.
			code = statusClientClosed
		}

		// forward only fails to finish when ReverseProxy panics to abort a
		// response it has already started sending (http.ErrAbortHandler).
		// If the client is still there, it got part of a response: a status
		// code, probably 200, and half a body, or only a closed connection
		// if nothing had left steer's buffers yet.
		aborted := !finished && rec.status != 0 && client.Err() == nil

		elapsed := time.Since(start)
		p.metrics.requests.WithLabelValues(strconv.Itoa(code)).Inc()
		p.metrics.duration.Observe(elapsed.Seconds())

		backend := ""
		if last != nil {
			backend = last.URL.String()
		}
		attrs := []any{
			"method", r.Method,
			"path", r.URL.Path,
			"status", code,
			"backend", backend,
			"attempts", len(tried),
			"duration_ms", float64(elapsed.Microseconds()) / 1000,
		}
		level := slog.LevelInfo
		if aborted {
			p.metrics.aborted.Inc()
			attrs = append(attrs, "aborted", true)
			level = slog.LevelWarn
		}
		slog.Log(context.Background(), level, "request", attrs...)
	}()

	// forward is the pick, try, maybe retry loop. It's a closure so it can
	// update tried and last, which the deferred function above reads.
	forward := func() {
		b := p.Next(tried)
		if b == nil {
			if p.anyInRotation() {
				// Turned away because every backend is at its cap.
				p.metrics.shed.Inc()
				http.Error(rec, "every backend is busy", http.StatusServiceUnavailable)
				return
			}
			http.Error(rec, "no healthy backends", http.StatusServiceUnavailable)
			return
		}
		for {
			tried[b] = true
			last = b

			slog.Debug("picked backend", "path", r.URL.Path, "backend", b.URL.String(), "in_flight", b.Active())
			err := b.serve(rec, r, p.metrics)
			if err == nil {
				p.answered(b, rec.status)
				return
			}

			// If the client hung up, the backend did nothing wrong. Don't take a
			// healthy backend out of rotation because someone closed a tab.
			if client.Err() != nil {
				return
			}

			// steer's deadline for the whole request ran out. The backend may
			// only have had the last few milliseconds of the budget, after
			// other backends used up the rest, so leave it in rotation.
			if r.Context().Err() != nil {
				slog.Warn("request timed out",
					"method", r.Method,
					"path", r.URL.Path,
					"backend", b.URL.String(),
					"timeout", p.cfg.requestTimeout.String(),
				)
				http.Error(rec, "gateway timeout", http.StatusGatewayTimeout)
				return
			}

			// Retry if it's safe, there's another backend to try, and
			// retries haven't used up their share of the traffic.
			next, notRetried := p.retryOn(r, tried)
			attrs := []any{
				"method", r.Method,
				"path", r.URL.Path,
				"backend", b.URL.String(),
				"error", err.Error(),
				"will_retry", next != nil,
			}
			if next == nil {
				attrs = append(attrs, "why_not", notRetried)
			}
			slog.Warn("backend attempt failed", attrs...)

			timeout := isTimeout(err)
			reason := "request failed"
			if timeout {
				reason = "request timed out"
			}
			p.failed(b, reason)

			if next == nil {
				if timeout {
					http.Error(rec, "gateway timeout", http.StatusGatewayTimeout)
				} else {
					http.Error(rec, "bad gateway", http.StatusBadGateway)
				}
				return
			}
			b = next
		}
	}
	forward()
	finished = true
}

// retryOn returns the backend to retry r on, or nil and the reason not to.
func (p *Pool) retryOn(r *http.Request, tried map[*Backend]bool) (*Backend, string) {
	if !retryable(r) {
		return nil, "not safe to send twice"
	}
	next := p.Next(tried)
	if next == nil {
		return nil, "no other backend to try"
	}
	if !p.retries.allow() {
		p.metrics.retries.WithLabelValues("denied").Inc()
		return nil, "retry budget used up"
	}
	p.metrics.retries.WithLabelValues("sent").Inc()
	return next, ""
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

// isTimeout reports whether err means something ran out of time: connecting,
// waiting for headers, or a context deadline. All of those satisfy net.Error
// with Timeout() true.
func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// serve forwards one request to b, counting it as in flight while it runs,
// records the attempt in m, and returns the error if it failed.
//
// The bookkeeping is deferred so it happens however the call ends, including
// the panic ReverseProxy uses to abort a response it has already started
// sending. In phase 5 only the decrement was deferred, so an attempt that
// ended that way was never counted.
func (b *Backend) serve(w *statusRecorder, r *http.Request, m *metrics) (err error) {
	b.active.Add(1)
	start := time.Now()
	done := false
	defer func() {
		b.active.Add(-1)
		backend := b.URL.String()
		m.attempts.WithLabelValues(backend, outcome(r.Context(), err, done, w.status)).Inc()
		m.attemptDuration.WithLabelValues(backend).Observe(time.Since(start).Seconds())
	}()

	ctx := context.WithValue(r.Context(), failureKey{}, &err)
	b.Proxy.ServeHTTP(w, r.WithContext(ctx))
	done = true
	return err
}

// outcome is the code label for one attempt: the backend's status code if it
// answered in full, otherwise what went wrong. A failed attempt writes
// nothing (see recordFailure), so status is only set if the backend answered.
func outcome(ctx context.Context, err error, done bool, status int) string {
	switch {
	case done && err == nil:
		return strconv.Itoa(status)
	case isTimeout(err), errors.Is(ctx.Err(), context.DeadlineExceeded):
		return "timeout"
	case ctx.Err() != nil:
		return "canceled" // the client hung up: not the backend's fault
	case !done:
		return "aborted" // the answer started, then broke off
	default:
		return "error"
	}
}
