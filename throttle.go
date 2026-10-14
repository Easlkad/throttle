// Package throttle implements rate limiting algorithms behind one interface.
//
// Each algorithm (TokenBucket, LeakyBucket, FixedWindow, SlidingWindowLog,
// SlidingWindowCounter) is a pure step function over a small per-key state.
// A store keeps that state per key and calls the step under a lock or inside
// an atomic operation: Memory in this package, distributed stores in
// subpackages. Every store runs the same conformance tests, so all of them
// make the same decisions for the same traffic.
package throttle

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
)

// Never is the RetryAfter of a request that can never be allowed because it
// asks for more than the limiter's whole capacity.
const Never time.Duration = -1

// ErrInvalidN is returned by AllowN for a negative n.
var ErrInvalidN = errors.New("throttle: n must not be negative")

// Result is the decision for one request.
type Result struct {
	// Allowed reports whether the request may proceed.
	Allowed bool
	// Limit is the capacity: bucket size or requests per window.
	Limit int
	// Remaining is how many more single requests would be allowed right now.
	Remaining int
	// RetryAfter is how long to wait before the same request can be allowed.
	// It is zero when Allowed and Never when the request exceeds Limit.
	RetryAfter time.Duration
	// ResetAfter is how long until the key is back to full capacity, assuming
	// no more requests arrive.
	ResetAfter time.Duration
	// Wait is how long an allowed request must be delayed before it runs: its
	// turn in the queue. Only LeakyBucket sets it.
	Wait time.Duration
}

// Limiter decides whether requests for a key may proceed.
type Limiter interface {
	// Allow is AllowN(ctx, key, 1).
	Allow(ctx context.Context, key string) (Result, error)
	// AllowN asks for n units at once. n == 0 reports the current state
	// without consuming anything. A denied request consumes nothing. The
	// error is for store failures only; a denial is not an error.
	AllowN(ctx context.Context, key string, n int) (Result, error)
}

// Algorithm is a rate limiting rule written as a pure function. S is its
// per-key state; the zero S is a key that has never been seen.
type Algorithm[S any] interface {
	// Validate reports whether the configuration is usable.
	Validate() error
	// Step applies a request of n units at now (Unix nanoseconds) to s and
	// returns the next state and the decision. n is never negative. Step may
	// reuse memory owned by s. If now is earlier than a time already recorded
	// in s, the recorded time is used: per key, time never goes backwards.
	Step(s S, now int64, n int) (S, Result)
}

// Clock tells the current time. Tests inject a fake one (see throttletest).
type Clock interface {
	Now() time.Time
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

// SystemClock is the real wall clock.
var SystemClock Clock = systemClock{}

// Rate is N events per Per, e.g. Rate{N: 10, Per: time.Second}.
type Rate struct {
	N   int
	Per time.Duration
}

// PerSecond is n events per second.
func PerSecond(n int) Rate { return Rate{N: n, Per: time.Second} }

// PerMinute is n events per minute.
func PerMinute(n int) Rate { return Rate{N: n, Per: time.Minute} }

// interval is the time for one event in nanoseconds, rounded down.
func (r Rate) interval() int64 { return int64(r.Per) / int64(r.N) }

func (r Rate) validate() error {
	if r.N <= 0 || r.Per <= 0 {
		return fmt.Errorf("throttle: rate %d per %v must be positive", r.N, r.Per)
	}
	if r.interval() < 1 {
		return fmt.Errorf("throttle: rate %d per %v is faster than one per nanosecond", r.N, r.Per)
	}
	return nil
}

// validateBucket checks a capacity and the rate that fills or drains it.
// capacity*interval must fit in int64 nanoseconds.
func validateBucket(name string, capacity int, rate Rate) error {
	if capacity <= 0 {
		return fmt.Errorf("throttle: %s.Capacity must be positive", name)
	}
	if err := rate.validate(); err != nil {
		return err
	}
	if int64(capacity) > math.MaxInt64/rate.interval() {
		return fmt.Errorf("throttle: %s capacity %d at %v per event is too long", name, capacity, time.Duration(rate.interval()))
	}
	return nil
}

func validateWindow(name string, limit int, window time.Duration) error {
	if limit <= 0 {
		return fmt.Errorf("throttle: %s.Limit must be positive", name)
	}
	if window <= 0 {
		return fmt.Errorf("throttle: %s.Window must be positive", name)
	}
	return nil
}

// windowStart is the start of the window that contains now. Windows are
// aligned to the Unix epoch.
func windowStart(now, window int64) int64 {
	m := now % window
	if m < 0 {
		m += window
	}
	return now - m
}
