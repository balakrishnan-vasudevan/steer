// backend is a toy HTTP server we put behind the load balancer.
// Run several copies on different ports to simulate a fleet, and use the
// flags to break one on purpose.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync/atomic"
	"time"
)

// connKey finds the per-connection flag that says whether this connection
// has carried a real request yet. See ConnContext below.
type connKey struct{}

func main() {
	port := flag.Int("port", 8081, "port to listen on")
	delay := flag.Duration("delay", 0,
		"artificial latency per request (e.g. 200ms); a long one like 1h makes a backend that never answers")
	stall := flag.Bool("stall", false,
		"send the status line, headers and half the body, then stop sending without closing the connection")
	fail := flag.Bool("fail", false,
		"answer every request with a 500 straight away, like a backend whose database is down (health checks still pass)")
	warmup := flag.Duration("warmup", 0,
		"act like a freshly started process for this long: requests take up to -cold-delay longer, falling to nothing by the end")
	coldDelay := flag.Duration("cold-delay", 200*time.Millisecond,
		"how much longer a request takes right after starting, with -warmup")
	capacity := flag.Int("capacity", 0,
		"work on at most this many requests at once; the rest wait their turn, and every request that starts is finished, even if the caller has gone (0 = no limit)")
	flag.Parse()

	name := fmt.Sprintf("backend-%d", *port)
	started := time.Now()

	// Counters for /stats, so an experiment can see what steer sent here.
	var conns, requests, inProgress atomic.Int64

	// A worker pool with *capacity workers, as a channel used as a
	// semaphore: sending takes a slot, receiving gives it back.
	var slots chan struct{}
	if *capacity > 0 {
		slots = make(chan struct{}, *capacity)
	}

	// coldExtra is how much longer a request takes because the process
	// is still warming up: all of -cold-delay at the start, nothing once
	// -warmup has passed.
	coldExtra := func() time.Duration {
		since := time.Since(started)
		if *warmup <= 0 || since >= *warmup {
			return 0
		}
		left := 1 - float64(since)/float64(*warmup)
		return time.Duration(float64(*coldDelay) * left)
	}

	mux := http.NewServeMux()

	// The main endpoint: say who answered, so we can see where the LB sent us.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		inProgress.Add(1)
		defer inProgress.Add(-1)
		// Count each connection once, on its first real request. Health
		// checks open a fresh connection every time, so counting every
		// accepted connection would mix them in.
		if used, ok := r.Context().Value(connKey{}).(*atomic.Bool); ok && used.CompareAndSwap(false, true) {
			conns.Add(1)
		}

		if *fail {
			http.Error(w, name+" is broken", http.StatusInternalServerError)
			return
		}

		work := *delay + coldExtra()
		if slots != nil {
			// Wait for a free worker, then do the work whether or not the
			// caller is still waiting. Most real servers can't tell that
			// the client gave up, so they finish the job anyway.
			slots <- struct{}{}
			time.Sleep(work)
			<-slots
		} else {
			// Wait out the delay, unless the caller gives up first. A plain
			// time.Sleep would keep this goroutine around for the full
			// delay even after steer had stopped waiting.
			select {
			case <-time.After(work):
			case <-r.Context().Done():
				return
			}
		}

		if *stall {
			// Send the first half of the usual answer and push it out to
			// the client, then go quiet. The client has a 200 and half an
			// answer, and nothing tells it the rest isn't coming.
			fmt.Fprintf(w, "hello from %s", name)
			http.NewResponseController(w).Flush()
			<-r.Context().Done()
			return
		}
		fmt.Fprintf(w, "hello from %s (path=%s)\n", name, r.URL.Path)
	})

	// Health endpoint, polled by the LB's health checker. It answers
	// straight away whatever the other flags say, like a real health
	// endpoint that doesn't touch whatever the real requests are stuck on.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})

	// What this backend has seen so far, for experiments.
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "connections %d\nrequests %d\nin_progress %d\n",
			conns.Load(), requests.Load(), inProgress.Load())
	})

	srv := &http.Server{
		Addr:    fmt.Sprintf(":%d", *port),
		Handler: mux,
		// Give every connection its own flag, which the handler for /
		// flips the first time the connection carries a real request.
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			return context.WithValue(ctx, connKey{}, new(atomic.Bool))
		},
	}
	log.Printf("%s listening on %s (delay=%s stall=%t fail=%t warmup=%s capacity=%d)",
		name, srv.Addr, *delay, *stall, *fail, *warmup, *capacity)
	log.Fatal(srv.ListenAndServe())
}
