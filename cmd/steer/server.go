package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

// newServer is the client-facing side of steer. Up to phase 5 this was
// http.ListenAndServe, which uses a Server with every timeout at zero, and
// zero means no limit: a client could open a connection and take as long as
// it liked to send a request, or sit on an idle connection forever, holding
// a goroutine and a file descriptor the whole time.
//
// There's deliberately no ReadTimeout or WriteTimeout. Those cover the whole
// request body and the whole response, so they'd cut off a slow upload or a
// long download. The pool's request timeout covers that, per request.
func newServer(h http.Handler, readHeaderTimeout, idleTimeout time.Duration) *http.Server {
	return &http.Server{
		Handler: h,

		// How long a client gets to send the request line and headers,
		// counted from when the connection is accepted.
		ReadHeaderTimeout: readHeaderTimeout,

		// How long a kept-alive connection may sit idle between requests.
		// If this is zero, Go uses ReadTimeout, and if that's zero too,
		// idle connections are kept forever.
		IdleTimeout: idleTimeout,
	}
}

// run serves on ln until ctx is cancelled (steer gets Ctrl-C or SIGTERM),
// then shuts down gracefully:
//
//  1. stop accepting connections (the listener closes, so new ones are refused)
//  2. close idle connections
//  3. wait for requests in flight to finish, for up to drain
//
// If requests are still running after drain, it closes their connections
// and returns an error. A drain of zero means wait as long as it takes.
func run(ctx context.Context, srv *http.Server, ln net.Listener, drain time.Duration) error {
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()

	select {
	case err := <-errc:
		return err // Serve only returns by itself if something went wrong
	case <-ctx.Done():
	}

	slog.Info("shutting down: refusing new connections, waiting for requests in flight",
		"drain_timeout", drain.String())

	shutdownCtx := context.Background()
	if drain > 0 {
		var cancel context.CancelFunc
		shutdownCtx, cancel = context.WithTimeout(shutdownCtx, drain)
		defer cancel()
	}
	if err := srv.Shutdown(shutdownCtx); err != nil {
		srv.Close()
		return fmt.Errorf("requests still in flight after %s, cut them off: %w", drain, err)
	}
	return nil
}
