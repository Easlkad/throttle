package throttle

import (
	"math"
	"time"
)

// SlidingWindowCounter approximates SlidingWindowLog with two counters: the
// current fixed window and the previous one. The previous count is weighted
// by how much of it still overlaps the sliding window, assuming its requests
// were spread evenly. State is constant size; the estimate can be off when
// traffic in the previous window was bunched up.
type SlidingWindowCounter struct {
	Limit  int
	Window time.Duration
}

// SlidingWindowCounterState is the current window and the counts of it and of
// the window before it.
type SlidingWindowCounterState struct {
	Start int64 // Unix nanoseconds; 0 for a new key
	Curr  int
	Prev  int
}

func (c SlidingWindowCounter) Validate() error {
	return validateWindow("SlidingWindowCounter", c.Limit, c.Window)
}

func (c SlidingWindowCounter) Step(s SlidingWindowCounterState, now int64, n int) (SlidingWindowCounterState, Result) {
	w := int64(c.Window)
	start := windowStart(now, w)
	if start < s.Start {
		now, start = s.Start, s.Start
	}
	var prev, curr int
	switch start {
	case s.Start:
		prev, curr = s.Prev, s.Curr
	case s.Start + w:
		prev = s.Curr
	}
	elapsed := now - start
	est := float64(prev)*float64(w-elapsed)/float64(w) + float64(curr)

	r := Result{Limit: c.Limit}
	if n > c.Limit {
		r.RetryAfter = Never
	} else if est+float64(n) <= float64(c.Limit) {
		curr += n
		est += float64(n)
		r.Allowed = true
	} else {
		r.RetryAfter = c.retryAfter(prev, curr, n, elapsed)
	}
	r.Remaining = max(0, int(math.Floor(float64(c.Limit)-est)))
	switch {
	case curr > 0:
		r.ResetAfter = time.Duration(start + 2*w - now)
	case prev > 0:
		r.ResetAfter = time.Duration(start + w - now)
	}
	return SlidingWindowCounterState{Start: start, Curr: curr, Prev: prev}, r
}

// retryAfter solves prev*(w-e)/w + curr + n <= Limit for the earliest offset
// e into a window, then turns it into a wait from elapsed.
func (c SlidingWindowCounter) retryAfter(prev, curr, n int, elapsed int64) time.Duration {
	w := float64(c.Window)
	if free := c.Limit - curr - n; free >= 0 {
		// Only the previous window's share has to fade; prev > 0 here.
		e := w * (1 - float64(free)/float64(prev))
		return time.Duration(math.Ceil(e)) - time.Duration(elapsed)
	}
	// Even an empty previous window is not enough: wait for the next window,
	// where today's count becomes the previous one and fades in turn.
	e := w * (1 - float64(c.Limit-n)/float64(curr))
	return c.Window - time.Duration(elapsed) + time.Duration(math.Ceil(e))
}
