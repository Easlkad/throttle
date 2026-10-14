package throttle

import "time"

// FixedWindow allows Limit requests per Window, with windows aligned to the
// Unix epoch. It is the cheapest algorithm, but a client can send Limit
// requests at the end of one window and Limit more at the start of the next:
// up to 2*Limit within a moment around the boundary.
type FixedWindow struct {
	Limit  int
	Window time.Duration
}

// FixedWindowState is the current window and how much of it is used.
type FixedWindowState struct {
	Start int64 // Unix nanoseconds; 0 for a new key
	Count int
}

func (f FixedWindow) Validate() error { return validateWindow("FixedWindow", f.Limit, f.Window) }

func (f FixedWindow) Step(s FixedWindowState, now int64, n int) (FixedWindowState, Result) {
	w := int64(f.Window)
	start := windowStart(now, w)
	count := 0
	if start <= s.Start {
		now, start, count = max(now, s.Start), s.Start, s.Count
	}
	end := start + w

	r := Result{Limit: f.Limit}
	if n > f.Limit {
		r.RetryAfter = Never
	} else if count+n <= f.Limit {
		count += n
		r.Allowed = true
	} else {
		r.RetryAfter = time.Duration(end - now)
	}
	r.Remaining = f.Limit - count
	if count > 0 {
		r.ResetAfter = time.Duration(end - now)
	}
	return FixedWindowState{Start: start, Count: count}, r
}
