package pool

import (
	"math"
	"testing"
	"time"
)

func TestSlowStartWeight(t *testing.T) {
	p, err := New(urls, RoundRobin, WithSlowStart(10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	b := p.Backends()[0]
	now := time.Now().UnixNano()
	sec := int64(time.Second)

	for _, c := range []struct {
		name                  string
		upSince, ejectedUntil int64
		want                  float64
	}{
		{"up since steer started", 0, 0, 1},
		{"just came back", now, 0, 0.1},
		{"back for 5s of 10s", now - 5*sec, 0, 0.5},
		{"back for longer than slow start", now - 20*sec, 0, 1},
		{"ejection ended 2s ago", now - 20*sec, now - 2*sec, 0.2},
	} {
		b.upSince.Store(c.upSince)
		b.ejectedUntil.Store(c.ejectedUntil)
		if got := p.weight(b, now); math.Abs(got-c.want) > 1e-9 {
			t.Errorf("%s: weight %v, want %v", c.name, got, c.want)
		}
	}
}

func TestComingBackStartsSlowStart(t *testing.T) {
	p, err := New(urls, RoundRobin, WithSlowStart(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	b := p.Backends()[0]
	if w := p.weight(b, time.Now().UnixNano()); w != 1 {
		t.Errorf("weight %v before any restart, want 1", w)
	}
	b.SetAlive(false, "test")
	b.SetAlive(true, "test") // what a passing health check does
	if w := p.weight(b, time.Now().UnixNano()); w > 0.11 {
		t.Errorf("weight %v just after coming back, want about 0.1", w)
	}

	off, err := New(urls, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	ob := off.Backends()[0]
	ob.SetAlive(false, "test")
	ob.SetAlive(true, "test")
	if w := off.weight(ob, time.Now().UnixNano()); w != 1 {
		t.Errorf("weight %v with slow start off, want 1", w)
	}
}

// Backlog #24: round robin hands a backend that has just restarted a full
// share straight away. During slow start it gets a share in proportion to
// its weight instead.
func TestSlowStartRoundRobinShare(t *testing.T) {
	p, err := New(urls, RoundRobin, WithSlowStart(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	b := p.Backends()
	b[2].upSince.Store(time.Now().UnixNano()) // just came back: weight 0.1

	const picks = 21000
	counts := map[*Backend]int{}
	for range picks {
		counts[p.Next(nil)]++
	}
	// Weights 1, 1 and 0.1: shares of 1/2.1, 1/2.1 and 0.1/2.1.
	want := map[*Backend]float64{b[0]: 10000, b[1]: 10000, b[2]: 1000}
	for bb, w := range want {
		if got := float64(counts[bb]); got < 0.9*w || got > 1.1*w {
			t.Errorf("%s got %v picks, want about %v", bb.URL, got, w)
		}
	}
}

// Least connections counts a slow-starting backend as busier than it is:
// at a weight of 0.1, each request in flight counts as ten.
func TestSlowStartLeastConnections(t *testing.T) {
	p, err := New(urls[:2], LeastConnections, WithSlowStart(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	warm, cold := p.Backends()[0], p.Backends()[1]
	cold.upSince.Store(time.Now().UnixNano())

	warm.active.Store(5) // counts as 6 with the new request; idle cold counts as 10
	if got := p.Next(nil); got != warm {
		t.Errorf("picked %s, want the warm backend with 5 in flight", got.URL)
	}
	warm.active.Store(10) // 11 against 10
	if got := p.Next(nil); got != cold {
		t.Errorf("picked %s, want the cold one once the warm one is busier", got.URL)
	}
}
