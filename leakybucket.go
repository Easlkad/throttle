package throttle

import "time"

// LeakyBucket is a queue of up to Capacity requests that drains at Rate. A
// request that fits in the queue is allowed with a Wait, its turn in the
// queue; a request that does not fit is denied. Unlike TokenBucket, a burst is
// not let through at once: it comes out evenly spaced at Rate.
type LeakyBucket struct {
	Capacity int
	Rate     Rate
}

// LeakyBucketState is the time the queue becomes empty. The backlog at now is
// Drained - now; the queue holds backlog / interval requests.
type LeakyBucketState struct {
	Drained int64 // Unix nanoseconds; 0 for a new key
}

func (b LeakyBucket) Validate() error { return validateBucket("LeakyBucket", b.Capacity, b.Rate) }

func (b LeakyBucket) Step(s LeakyBucketState, now int64, n int) (LeakyBucketState, Result) {
	iv := b.Rate.interval()
	full := int64(b.Capacity) * iv
	backlog := max(0, s.Drained-now)

	r := Result{Limit: b.Capacity}
	if n > b.Capacity {
		r.RetryAfter = Never
	} else if cost := int64(n) * iv; backlog+cost <= full {
		r.Allowed = true
		r.Wait = time.Duration(backlog)
		backlog += cost
	} else {
		r.RetryAfter = time.Duration(backlog + cost - full)
	}
	r.Remaining = int(max(0, full-backlog) / iv)
	r.ResetAfter = time.Duration(backlog)
	return LeakyBucketState{Drained: now + backlog}, r
}
