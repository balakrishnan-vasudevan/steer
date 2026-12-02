// backend is a toy HTTP server we put behind the load balancer.
// Run several copies on different ports to simulate a fleet, and use the
// flags to break one on purpose.
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"time"
)

func main() {
	port := flag.Int("port", 8081, "port to listen on")
	delay := flag.Duration("delay", 0,
		"artificial latency per request (e.g. 200ms); a long one like 1h makes a backend that never answers")
	stall := flag.Bool("stall", false,
		"send the status line, headers and half the body, then stop sending without closing the connection")
	flag.Parse()

	name := fmt.Sprintf("backend-%d", *port)

	mux := http.NewServeMux()

	// The main endpoint: say who answered, so we can see where the LB sent us.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		// Wait out the delay, unless the caller gives up first. A plain
		// time.Sleep would keep this goroutine around for the full delay
		// even after steer had stopped waiting.
		select {
		case <-time.After(*delay):
		case <-r.Context().Done():
			return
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
	// straight away even with -delay or -stall, like a real health endpoint
	// that doesn't touch whatever the real requests are stuck on.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		fmt.Fprintln(w, "ok")
	})

	addr := fmt.Sprintf(":%d", *port)
	log.Printf("%s listening on %s (delay=%s stall=%t)", name, addr, *delay, *stall)
	log.Fatal(http.ListenAndServe(addr, mux))
}
