package pool

import "sync"

// retryBurst is how many retries a quiet steer can still send in a row: the
// most the budget below can save up.
const retryBurst = 10

// retryBudget caps retries as a share of requests. It's a token bucket:
// every request adds share of a token (0.2, say), and every retry spends a
// whole one. So over time, retries can't add more than share to the load,
// however many attempts fail.
//
// Without it, when backends time out because they're overloaded, every
// timed-out request is sent again to another backend that is probably just
// as busy, and the extra work makes the overload worse.
type retryBudget struct {
	mu     sync.Mutex
	share  float64
	tokens float64
}

// newRetryBudget returns nil for a share of 0, meaning no limit. The methods
// below work on a nil budget, so callers don't need to check.
func newRetryBudget(share float64) *retryBudget {
	if share == 0 {
		return nil
	}
	return &retryBudget{share: share, tokens: retryBurst}
}

// request records a new client request, which earns a little more budget.
func (rb *retryBudget) request() {
	if rb == nil {
		return
	}
	rb.mu.Lock()
	rb.tokens = min(retryBurst, rb.tokens+rb.share)
	rb.mu.Unlock()
}

// allow reports whether there's budget for one more retry, and spends it.
func (rb *retryBudget) allow() bool {
	if rb == nil {
		return true
	}
	rb.mu.Lock()
	defer rb.mu.Unlock()
	if rb.tokens < 1 {
		return false
	}
	rb.tokens--
	return true
}
