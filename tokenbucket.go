package throttle

import "time"

// TokenBucket holds up to Capacity tokens and refills them at Rate. A request
// of n takes n tokens. A full bucket lets a burst of Capacity requests through
// at once; after that, requests pass at Rate.
type TokenBucket struct {
	Capacity int
	Rate     Rate
}

// TokenBucketState stores the bucket level as banked refill time rather than
// a token count: tokens = Credit / interval. Integer nanoseconds keep the
// arithmetic exact, with no float drift.
type TokenBucketState struct {
	Credit int64 // nanoseconds of refill banked, at most Capacity * interval
	Last   int64 // Unix nanoseconds of the last update; 0 for a new key
}

func (b TokenBucket) Validate() error { return validateBucket("TokenBucket", b.Capacity, b.Rate) }

func (b TokenBucket) Step(s TokenBucketState, now int64, n int) (TokenBucketState, Result) {
	iv := b.Rate.interval()
	full := int64(b.Capacity) * iv
	credit := full
	if s.Last != 0 {
		now = max(now, s.Last)
		credit = min(full, s.Credit+(now-s.Last))
	}

	r := Result{Limit: b.Capacity}
	if n > b.Capacity {
		r.RetryAfter = Never
	} else if cost := int64(n) * iv; credit >= cost {
		credit -= cost
		r.Allowed = true
	} else {
		r.RetryAfter = time.Duration(cost - credit)
	}
	r.Remaining = int(credit / iv)
	r.ResetAfter = time.Duration(full - credit)
	return TokenBucketState{Credit: credit, Last: now}, r
}
