package pool

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// scriptedBackend answers its requests with codes, in order, repeating the
// last one once it runs out.
func scriptedBackend(t *testing.T, codes ...int) *httptest.Server {
	t.Helper()
	var n atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(n.Add(1) - 1)
		w.WriteHeader(codes[min(i, len(codes)-1)])
	}))
	t.Cleanup(srv.Close)
	return srv
}

// Backlog #21: a backend that fails fast answers sooner than the others, so
// least-conn sees it idle and sends it more than its share. Ejection takes
// it out after a few 500s in a row, whatever its health checks say.
func TestFast500sGetEjected(t *testing.T) {
	bad := scriptedBackend(t, http.StatusInternalServerError)
	good, _ := startBackend(t, "good")
	p, err := New([]string{bad.URL, good.URL}, RoundRobin, WithEjection(3, time.Minute, 50))
	if err != nil {
		t.Fatal(err)
	}

	codes := map[int]int{}
	for range 20 {
		codes[do(t, p, http.MethodGet, nil).Code]++
	}
	// Taking turns: bad, good, bad, good, bad (the third 500 in a row),
	// then good for the rest.
	if codes[500] != 3 || codes[200] != 17 {
		t.Errorf("got %v, want 3 500s and 17 200s", codes)
	}
	if !p.Backends()[0].Ejected() {
		t.Error("the backend answering 500s should be ejected")
	}
	if got := testutil.ToFloat64(p.metrics.ejections.WithLabelValues(bad.URL)); got != 1 {
		t.Errorf("ejections = %v, want 1", got)
	}
}

func TestGoodAnswerResetsThe5xxCount(t *testing.T) {
	srv := scriptedBackend(t, 500, 500, 200, 404, 500, 500, 500)
	p, err := New([]string{srv.URL}, RoundRobin, WithEjection(3, time.Minute, 50))
	if err != nil {
		t.Fatal(err)
	}
	b := p.Backends()[0]

	for i := range 6 {
		do(t, p, http.MethodGet, nil)
		if b.Ejected() {
			t.Fatalf("ejected after request %d: the 200 and the 404 should have started the count again", i+1)
		}
	}
	do(t, p, http.MethodGet, nil) // the third 500 in a row
	if !b.Ejected() {
		t.Fatal("not ejected after three 500s in a row")
	}
	// One backend can always be ejected, even if it's the only one.
	if rec := do(t, p, http.MethodGet, nil); rec.Code != http.StatusServiceUnavailable {
		t.Errorf("got %d with the only backend ejected, want 503", rec.Code)
	}
}

// Each ejection in a row lasts twice as long as the last, so a backend that
// keeps failing spends less and less time back in rotation.
func TestEjectionDoublesEachTime(t *testing.T) {
	p, err := New(urls, RoundRobin, WithEjection(5, time.Second, 100))
	if err != nil {
		t.Fatal(err)
	}
	b := p.Backends()[0]

	ejectFor := func(want time.Duration) {
		t.Helper()
		b.ejectedUntil.Store(0) // pretend the last ejection is over
		before := time.Now().UnixNano()
		if !p.eject(b, "test") {
			t.Fatal("eject refused")
		}
		got := time.Duration(b.ejectedUntil.Load() - before)
		if got < want || got > want+100*time.Millisecond {
			t.Errorf("ejected for %s, want %s", got, want)
		}
	}
	for _, want := range []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second} {
		ejectFor(want)
	}

	// Ejecting a backend that's already out changes nothing.
	if p.eject(b, "again") {
		t.Error("ejected a backend that was already ejected")
	}

	// One good answer and the next ejection is a short one again.
	p.answered(b, http.StatusOK)
	ejectFor(time.Second)

	// However many times in a row, never more than five minutes.
	b.ejections.Store(30)
	ejectFor(5 * time.Minute)
}

// If every backend is slow because all of them are overloaded, ejecting
// them one after another would leave nothing to send requests to.
func TestEjectionLimit(t *testing.T) {
	four := append(append([]string{}, urls...), "http://localhost:8084")
	p, err := New(four, RoundRobin, WithEjection(5, time.Minute, 50))
	if err != nil {
		t.Fatal(err)
	}
	b := p.Backends()
	if !p.eject(b[0], "test") || !p.eject(b[1], "test") {
		t.Fatal("couldn't eject two of four with a 50% limit")
	}
	if p.eject(b[2], "test") {
		t.Error("ejected a third backend of four with a 50% limit")
	}
}

// Backlog #23's overload: both backends time out. Phase 6 marked both down
// and answered every request after that with a 503 until a health check
// passed. Now the second one can't be ejected, so it stays in rotation.
func TestEjectionNeverEmptiesThePool(t *testing.T) {
	a, b := hungBackend(t), hungBackend(t)
	p, err := New([]string{a.URL, b.URL}, RoundRobin, WithBackendTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if rec := do(t, p, http.MethodGet, nil); rec.Code != http.StatusGatewayTimeout {
		t.Errorf("got %d, want 504", rec.Code)
	}
	if p.Backends()[0].InRotation() {
		t.Error("a timed out first and should be ejected")
	}
	if !p.Backends()[1].InRotation() {
		t.Error("b should stay in rotation: ejecting it too would leave nothing")
	}
}

// Backlog #56: a backend that hangs on real requests can still pass its
// health checks. In phase 6 the next passing check put it straight back.
func TestEjectedBackendStaysOutWhileHealthChecksPass(t *testing.T) {
	a, _ := startBackend(t, "a") // answers /healthz with a 200
	b, _ := startBackend(t, "b")
	p, err := New([]string{a.URL, b.URL}, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	ejected := p.Backends()[0]
	p.eject(ejected, "test")

	p.checkAll(context.Background(), &http.Client{Timeout: time.Second}, "/healthz")
	if !ejected.IsAlive() {
		t.Fatal("the health check should pass")
	}
	for range 10 {
		if p.Next(nil) == ejected {
			t.Fatal("picked an ejected backend")
		}
	}
}

// With ejection off, a failed request marks the backend down until a
// health check brings it back, as in phase 6.
func TestEjectionOffMarksBackendDown(t *testing.T) {
	live, _ := startBackend(t, "live")
	p, err := New([]string{deadURL(), live.URL}, RoundRobin, WithEjection(5, 0, 50))
	if err != nil {
		t.Fatal(err)
	}
	if rec := do(t, p, http.MethodGet, nil); rec.Code != http.StatusOK {
		t.Errorf("got %d, want 200", rec.Code)
	}
	dead := p.Backends()[0]
	if dead.IsAlive() || dead.Ejected() {
		t.Errorf("alive = %v, ejected = %v; want marked down, not ejected", dead.IsAlive(), dead.Ejected())
	}
}

func TestRegisterExposesEjectedAndWeight(t *testing.T) {
	p, err := New(urls, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	if err := p.Register(reg); err != nil {
		t.Fatal(err)
	}
	p.eject(p.Backends()[1], "test")

	want := `
# HELP steer_backend_ejected 1 if the backend is ejected right now, 0 if not.
# TYPE steer_backend_ejected gauge
steer_backend_ejected{backend="http://localhost:8081"} 0
steer_backend_ejected{backend="http://localhost:8082"} 1
steer_backend_ejected{backend="http://localhost:8083"} 0
# HELP steer_backend_weight The backend's share of traffic compared with one that has been up a while: 1, or less during slow start.
# TYPE steer_backend_weight gauge
steer_backend_weight{backend="http://localhost:8081"} 1
steer_backend_weight{backend="http://localhost:8082"} 1
steer_backend_weight{backend="http://localhost:8083"} 1
`
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want),
		"steer_backend_ejected", "steer_backend_weight"); err != nil {
		t.Error(err)
	}
}

func TestNewRejectsBadPhase7Options(t *testing.T) {
	for name, opt := range map[string]Option{
		"no idle connections":   WithMaxIdlePerBackend(0),
		"negative 5xx count":    WithEjection(-1, time.Second, 50),
		"negative eject time":   WithEjection(5, -time.Second, 50),
		"eject over 100%":       WithEjection(5, time.Second, 101),
		"negative retry budget": WithRetryBudget(-0.1),
		"negative slow start":   WithSlowStart(-time.Second),
		"negative in flight":    WithMaxInFlight(-1),
	} {
		if _, err := New(urls, RoundRobin, opt); err == nil {
			t.Errorf("%s: New accepted it", name)
		}
	}
}

func TestNextSkipsBackendsAtTheirCap(t *testing.T) {
	p, err := New(urls[:2], RoundRobin, WithMaxInFlight(1))
	if err != nil {
		t.Fatal(err)
	}
	b := p.Backends()
	b[0].active.Store(1)
	for range 4 {
		if got := p.Next(nil); got != b[1] {
			t.Fatalf("picked %v, want the backend with room", got.URL)
		}
	}
	b[1].active.Store(1)
	if got := p.Next(nil); got != nil {
		t.Errorf("picked %s with every backend at its cap", got.URL)
	}
}

// When every backend is at its cap, steer says so straight away, rather
// than piling more onto a backend that's already behind.
func TestEveryBackendBusyIs503StraightAway(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		entered <- struct{}{}
		<-release
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	p, err := New([]string{srv.URL}, RoundRobin, WithMaxInFlight(2))
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		go p.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
		<-entered
	}

	start := time.Now()
	rec := do(t, p, http.MethodGet, nil)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "busy") {
		t.Errorf("got %d %q, want 503 \"every backend is busy\"", rec.Code, rec.Body.String())
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Errorf("took %s, want straight away", elapsed)
	}
	if got := testutil.ToFloat64(p.metrics.shed); got != 1 {
		t.Errorf("shed = %v, want 1", got)
	}
}
