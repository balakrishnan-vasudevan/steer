package pool

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// Backlog #22: Go keeps 2 idle connections per backend. Three bursts of 20
// requests at once open 20 connections, close 18 of them, and open 18 new
// ones for each burst after that. With room for 100 idle connections, the
// later bursts reuse the first 20.
func TestIdleConnectionsAreReused(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(20 * time.Millisecond) // long enough for the 20 to overlap
		io.WriteString(w, "ok")
	}))
	t.Cleanup(srv.Close)

	opened := func(maxIdle int) float64 {
		p, err := New([]string{srv.URL}, RoundRobin, WithMaxIdlePerBackend(maxIdle))
		if err != nil {
			t.Fatal(err)
		}
		for range 3 {
			var wg sync.WaitGroup
			for range 20 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
				}()
			}
			wg.Wait()
			time.Sleep(20 * time.Millisecond) // let the connections go back to the idle pool
		}
		// Labelled with the backend's URL, like every other metric.
		return testutil.ToFloat64(p.metrics.connections.WithLabelValues(srv.URL))
	}

	if n := opened(2); n < 40 {
		t.Errorf("with 2 idle connections kept: opened %v, want about 56", n)
	}
	if n := opened(100); n > 25 {
		t.Errorf("with 100 idle connections kept: opened %v, want about 20", n)
	}
}
