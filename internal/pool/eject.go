package pool

import (
	"fmt"
	"log/slog"
	"time"
)

// Passive outlier detection: what real requests say about a backend, as
// opposed to what its health checks say.
//
// Health checks only ask /healthz, and a backend whose real requests are
// failing can answer /healthz perfectly well (its database is down, or its
// worker pool is stuck). Up to phase 6, a failed request marked a backend
// down and the next passing health check, two seconds later, put it straight
// back. Ejection keeps it out for a while instead, however healthy /healthz
// looks, and for twice as long each time it happens again.

// Ejected reports whether b is ejected right now.
func (b *Backend) Ejected() bool {
	return b.ejectedAt(time.Now().UnixNano())
}

func (b *Backend) ejectedAt(now int64) bool {
	return now < b.ejectedUntil.Load()
}

// InRotation reports whether b can be picked right now: health checks say
// it's up, and it isn't ejected.
func (b *Backend) InRotation() bool {
	return b.IsAlive() && !b.Ejected()
}

// failed records that a request to b couldn't connect or timed out.
func (p *Pool) failed(b *Backend, reason string) {
	if p.cfg.ejectTime == 0 {
		// Ejection is off: mark it down until health checks bring it
		// back, as in phase 6.
		b.SetAlive(false, reason)
		return
	}
	p.eject(b, reason)
}

// answered records the status code b answered a request with.
func (p *Pool) answered(b *Backend, status int) {
	if status < 500 {
		// One good answer and it starts again from scratch: no run of
		// 5xx, and the next ejection, if there is one, is a short one.
		b.consecutive5xx.Store(0)
		b.ejections.Store(0)
		return
	}
	if p.cfg.ejectTime == 0 || p.cfg.eject5xx == 0 {
		return
	}
	if b.consecutive5xx.Add(1) >= int32(p.cfg.eject5xx) {
		if p.eject(b, fmt.Sprintf("%d answers of 5xx in a row", p.cfg.eject5xx)) {
			b.consecutive5xx.Store(0)
		}
	}
}

// eject takes b out of rotation for a while, unless it's already out or too
// many backends are out already. It reports whether it ejected b.
func (p *Pool) eject(b *Backend, reason string) bool {
	// One lock for the whole pool: deciding needs a count of everyone who
	// is out, and many requests can fail at the same moment.
	p.ejectMu.Lock()
	defer p.ejectMu.Unlock()

	now := time.Now()
	if b.ejectedAt(now.UnixNano()) {
		return false
	}
	out := 0
	for _, o := range p.backends {
		if o.ejectedAt(now.UnixNano()) {
			out++
		}
	}
	if out >= p.maxEjected() {
		slog.Debug("not ejecting: too many backends are out already",
			"backend", b.URL.String(), "reason", reason, "ejected", out)
		return false
	}

	// Each ejection in a row, without a good answer in between, lasts
	// twice as long as the one before.
	n := b.ejections.Add(1)
	d := p.cfg.ejectTime
	for i := int32(1); i < n && d < maxEjectTime; i++ {
		d *= 2
	}
	d = min(d, maxEjectTime)
	b.ejectedUntil.Store(now.Add(d).UnixNano())
	p.metrics.ejections.WithLabelValues(b.URL.String()).Inc()
	slog.Warn("backend ejected", "backend", b.URL.String(), "for", d.String(), "reason", reason, "in_a_row", n)
	return true
}

// maxEjected is how many backends may be ejected at once: maxEjectPercent
// of them, rounded down, but always at least one.
func (p *Pool) maxEjected() int {
	return max(1, len(p.backends)*p.cfg.maxEjectPercent/100)
}
