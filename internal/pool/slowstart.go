package pool

import "math/rand/v2"

// Slow start: a backend that has just come back gets a small share of
// traffic at first, growing to a full share over the slow start period.
//
// A process that has just started is often slower until its caches are warm
// and its connections are open. Round robin hands it a full share straight
// away, and requests pile up on it while it catches up.

// minWeight is where slow start begins: a tenth of a full share, like
// Envoy's default.
const minWeight = 0.1

// weight is b's share of traffic compared with a backend that has been up
// for a while: 1, except during slow start, when it grows from 0.1 to 1.
// now is in Unix nanoseconds.
func (p *Pool) weight(b *Backend, now int64) float64 {
	if p.cfg.slowStart == 0 {
		return 1
	}
	// Back since the later of: a health check putting it back, or the end
	// of its last ejection. Zero means it has been up since steer started.
	since := max(b.upSince.Load(), b.ejectedUntil.Load())
	if since == 0 {
		return 1
	}
	elapsed := now - since
	if elapsed >= int64(p.cfg.slowStart) {
		return 1
	}
	return max(minWeight, float64(elapsed)/float64(p.cfg.slowStart))
}

// weightedPick picks a backend at random, each with a chance in proportion
// to its weight. Round robin uses it while a backend is in slow start.
// Taking turns and skipping some of a slow-starting backend's turns would
// hand every skipped turn to whichever backend comes after it in the list.
func weightedPick(backends []*Backend, weights []float64) *Backend {
	total := 0.0
	for _, w := range weights {
		total += w
	}
	r := rand.Float64() * total
	for i, w := range weights {
		if r < w {
			return backends[i]
		}
		r -= w
	}
	return backends[len(backends)-1] // only reached through rounding
}
