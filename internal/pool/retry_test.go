package pool

import (
	"net/http"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestRetryBudget(t *testing.T) {
	// 0.25 rather than 0.2, so the sums come out exact in floating point.
	rb := newRetryBudget(0.25)

	// It starts with 10 retries saved up.
	for i := range 10 {
		if !rb.allow() {
			t.Fatalf("retry %d refused", i+1)
		}
	}
	if rb.allow() {
		t.Fatal("11th retry allowed with nothing saved up")
	}

	// Each request earns a quarter of a retry.
	for range 3 {
		rb.request()
	}
	if rb.allow() {
		t.Error("3 requests earned a whole retry; it should take 4")
	}
	rb.request()
	if !rb.allow() {
		t.Error("4 requests didn't earn a retry")
	}

	// It never saves up more than 10.
	for range 1000 {
		rb.request()
	}
	n := 0
	for rb.allow() {
		n++
	}
	if n != retryBurst {
		t.Errorf("saved up %d retries, want %d", n, retryBurst)
	}
}

func TestNoRetryBudgetMeansNoLimit(t *testing.T) {
	rb := newRetryBudget(0)
	rb.request()
	for i := range 1000 {
		if !rb.allow() {
			t.Fatalf("retry %d refused with no budget set", i+1)
		}
	}
}

func TestRetryDeniedWhenBudgetUsedUp(t *testing.T) {
	live, hits := startBackend(t, "live")
	p, err := New([]string{deadURL(), live.URL}, RoundRobin, WithRetryBudget(0.25))
	if err != nil {
		t.Fatal(err)
	}
	p.retries.tokens = 0 // as if retries had used it all up

	// Round robin starts at the dead backend. There's another backend to
	// retry on, but no budget left, so the client gets the failure.
	if rec := do(t, p, http.MethodGet, nil); rec.Code != http.StatusBadGateway {
		t.Errorf("got %d, want 502", rec.Code)
	}
	if hits.Load() != 0 {
		t.Errorf("retried anyway: the live backend got %d requests", hits.Load())
	}
	if got := testutil.ToFloat64(p.metrics.retries.WithLabelValues("denied")); got != 1 {
		t.Errorf("retries{denied} = %v, want 1", got)
	}
}

func TestRetrySentIsCounted(t *testing.T) {
	live, _ := startBackend(t, "live")
	p, err := New([]string{deadURL(), live.URL}, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	if rec := do(t, p, http.MethodGet, nil); rec.Code != http.StatusOK {
		t.Errorf("got %d, want 200", rec.Code)
	}
	if got := testutil.ToFloat64(p.metrics.retries.WithLabelValues("sent")); got != 1 {
		t.Errorf("retries{sent} = %v, want 1", got)
	}
}
