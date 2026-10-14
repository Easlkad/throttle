package throttle

import (
	"sort"
	"time"
)

// SlidingWindowLog allows Limit requests in any Window-long span. It records
// the time of every allowed unit, so it is exact, but its state grows to
// Limit timestamps per key.
type SlidingWindowLog struct {
	Limit  int
	Window time.Duration
}

// SlidingWindowLogState is the log of allowed units inside the window, oldest
// first, one Unix nanosecond timestamp per unit.
type SlidingWindowLogState struct {
	Log []int64
}

func (l SlidingWindowLog) Validate() error {
	return validateWindow("SlidingWindowLog", l.Limit, l.Window)
}

func (l SlidingWindowLog) Step(s SlidingWindowLogState, now int64, n int) (SlidingWindowLogState, Result) {
	w := int64(l.Window)
	log := s.Log
	if len(log) > 0 {
		now = max(now, log[len(log)-1])
	}
	// A unit logged at t counts during (t, t+w); at t+w it has expired.
	cut := now - w
	log = log[sort.Search(len(log), func(i int) bool { return log[i] > cut }):]

	r := Result{Limit: l.Limit}
	if n > l.Limit {
		r.RetryAfter = Never
	} else if len(log)+n <= l.Limit {
		for range n {
			log = append(log, now)
		}
		r.Allowed = true
	} else {
		// The oldest len+n-Limit units must expire first.
		r.RetryAfter = time.Duration(log[len(log)+n-l.Limit-1] + w - now)
	}
	r.Remaining = l.Limit - len(log)
	if len(log) > 0 {
		r.ResetAfter = time.Duration(log[len(log)-1] + w - now)
	} else {
		log = nil
	}
	return SlidingWindowLogState{Log: log}, r
}
