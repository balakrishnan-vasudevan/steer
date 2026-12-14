// loadgen sends requests at a steady average rate for a while, whether or
// not the earlier ones have come back, the way real users keep arriving
// whatever the server is going through. Like real users, they arrive at
// random moments (a Poisson process), so some milliseconds get several and
// some get none. At the end it prints one line per second of the run: how
// many requests were sent, how they ended, and how long they took.
package main

import (
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"
)

type result struct {
	sent   time.Duration // when it was sent, from the start of the run
	took   time.Duration
	status int // 0 if there was no response at all
}

func main() {
	url := flag.String("url", "http://localhost:8080/", "where to send requests")
	rate := flag.Int("rate", 100, "requests per second")
	length := flag.Duration("for", 10*time.Second, "how long to keep sending")
	timeout := flag.Duration("timeout", 5*time.Second, "how long each request may take before loadgen gives up on it")
	even := flag.Bool("even", false, "space requests exactly evenly instead of at random")
	slow := flag.Duration("slow", 100*time.Millisecond, "count a 2xx that took longer than this as slow")
	flag.Parse()

	client := &http.Client{
		Timeout: *timeout,
		// Plenty of idle connections, so loadgen itself doesn't open a new
		// connection for most requests.
		Transport: &http.Transport{MaxIdleConnsPerHost: 1000},
	}

	var mu sync.Mutex
	var results []result
	var wg sync.WaitGroup

	start := time.Now()
	gap := time.Second / time.Duration(*rate) // the average time between requests
	next := start
	for i := 0; next.Sub(start) < *length; i++ {
		// Random arrivals: the time to the next one is exponentially
		// distributed, with the same average gap.
		if *even {
			next = next.Add(gap)
		} else {
			next = next.Add(time.Duration(rand.ExpFloat64() * float64(gap)))
		}
		time.Sleep(time.Until(next))
		wg.Add(1)
		go func() {
			defer wg.Done()
			sent := time.Since(start)
			res := result{sent: sent}
			resp, err := client.Get(fmt.Sprintf("%s?n=%d", *url, i))
			if err == nil {
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				res.status = resp.StatusCode
			}
			res.took = time.Since(start) - sent
			mu.Lock()
			results = append(results, res)
			mu.Unlock()
		}()
	}
	wg.Wait()

	report(os.Stdout, results, *slow)
}

// report prints a line per second, grouped by when each request was sent.
func report(w io.Writer, results []result, slow time.Duration) {
	seconds := map[int][]result{}
	last := 0
	for _, r := range results {
		s := int(r.sent / time.Second)
		seconds[s] = append(seconds[s], r)
		last = max(last, s)
	}

	fmt.Fprintf(w, "%4s %6s %6s %6s %6s %7s %9s %9s\n", "t", "sent", "2xx", "slow", "5xx", "failed", "p50", "max")
	var all []result
	for s := 0; s <= last; s++ {
		line(w, fmt.Sprintf("%ds", s), seconds[s], slow)
		all = append(all, seconds[s]...)
	}
	line(w, "all", all, slow)
	fmt.Fprintf(w, "(slow: a 2xx that took over %s; failed: no response within the timeout, or no connection)\n", slow)
}

func line(w io.Writer, label string, rs []result, slow time.Duration) {
	var ok, slowOK, server, failed int
	var took []time.Duration
	for _, r := range rs {
		switch {
		case r.status == 0:
			failed++
		case r.status >= 500:
			server++
		case r.status < 300:
			ok++
			if r.took > slow {
				slowOK++
			}
		}
		took = append(took, r.took)
	}
	slices.Sort(took)
	p50, slowest := time.Duration(0), time.Duration(0)
	if len(took) > 0 {
		p50 = took[(len(took)-1)/2]
		slowest = took[len(took)-1]
	}
	fmt.Fprintf(w, "%4s %6d %6d %6d %6d %7d %9s %9s\n", label, len(rs), ok, slowOK, server, failed,
		p50.Round(100*time.Microsecond), slowest.Round(100*time.Microsecond))
}
