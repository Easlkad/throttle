// Package conformance is the shared test suite every throttle store must
// pass. The same tables run against Memory and the distributed stores, which
// shows that they all make the same decisions.
package conformance

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/throttletest"
)

// Factory returns a Limiter that runs alg (one of the throttle algorithm
// values, e.g. throttle.TokenBucket) and reads time from clock. Each call
// must return a limiter with no keys.
type Factory func(t testing.TB, alg any, clock throttle.Clock) throttle.Limiter

// t0 is aligned to every window used below, so offsets read as window times.
var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

const ms = time.Millisecond

// Run runs the whole suite.
func Run(t *testing.T, f Factory) {
	t.Run("Scenarios", func(t *testing.T) { runScenarios(t, f) })
	t.Run("Invariants", func(t *testing.T) { runInvariants(t, f) })
	t.Run("Concurrent", func(t *testing.T) { runConcurrent(t, f) })
	t.Run("KeysAreIsolated", func(t *testing.T) { runIsolation(t, f) })
	t.Run("NegativeN", func(t *testing.T) { runNegativeN(t, f) })
}

// step is one request at t0+at and the Result it must get.
type step struct {
	at    time.Duration
	n     int
	ok    bool
	rem   int
	retry time.Duration
	reset time.Duration
	wait  time.Duration
}

type scenario struct {
	name  string
	alg   any
	steps []step
}

var scenarios = []scenario{
	{"burst then refill", throttle.TokenBucket{Capacity: 3, Rate: throttle.PerSecond(10)}, []step{
		{at: 0, n: 1, ok: true, rem: 2, reset: 100 * ms},
		{at: 0, n: 1, ok: true, rem: 1, reset: 200 * ms},
		{at: 0, n: 1, ok: true, rem: 0, reset: 300 * ms},
		{at: 0, n: 1, rem: 0, retry: 100 * ms, reset: 300 * ms},
		{at: 50 * ms, n: 1, rem: 0, retry: 50 * ms, reset: 250 * ms},
		{at: 100 * ms, n: 1, ok: true, rem: 0, reset: 300 * ms},
		{at: time.Second, n: 0, ok: true, rem: 3},
		{at: time.Second, n: 2, ok: true, rem: 1, reset: 200 * ms},
		{at: time.Second, n: 4, rem: 1, retry: throttle.Never, reset: 200 * ms},
	}},
	{"n waits for enough tokens", throttle.TokenBucket{Capacity: 3, Rate: throttle.PerSecond(10)}, []step{
		{at: 0, n: 3, ok: true, rem: 0, reset: 300 * ms},
		{at: 150 * ms, n: 2, rem: 1, retry: 50 * ms, reset: 150 * ms},
		{at: 200 * ms, n: 2, ok: true, rem: 0, reset: 300 * ms},
	}},
	{"clock going back is ignored", throttle.TokenBucket{Capacity: 3, Rate: throttle.PerSecond(10)}, []step{
		{at: 100 * ms, n: 3, ok: true, rem: 0, reset: 300 * ms},
		{at: 0, n: 1, rem: 0, retry: 100 * ms, reset: 300 * ms},
	}},

	{"burst is queued and spaced", throttle.LeakyBucket{Capacity: 3, Rate: throttle.PerSecond(10)}, []step{
		{at: 0, n: 1, ok: true, rem: 2, reset: 100 * ms},
		{at: 0, n: 1, ok: true, rem: 1, reset: 200 * ms, wait: 100 * ms},
		{at: 0, n: 1, ok: true, rem: 0, reset: 300 * ms, wait: 200 * ms},
		{at: 0, n: 1, rem: 0, retry: 100 * ms, reset: 300 * ms},
		{at: 150 * ms, n: 1, ok: true, rem: 0, reset: 250 * ms, wait: 150 * ms},
		{at: 150 * ms, n: 1, rem: 0, retry: 50 * ms, reset: 250 * ms},
		{at: time.Second, n: 0, ok: true, rem: 3},
		{at: time.Second, n: 4, rem: 3, retry: throttle.Never},
	}},
	{"n takes n slots", throttle.LeakyBucket{Capacity: 3, Rate: throttle.PerSecond(10)}, []step{
		{at: 0, n: 2, ok: true, rem: 1, reset: 200 * ms},
		{at: 0, n: 1, ok: true, rem: 0, reset: 300 * ms, wait: 200 * ms},
	}},

	{"window resets at the boundary", throttle.FixedWindow{Limit: 3, Window: time.Second}, []step{
		{at: 0, n: 2, ok: true, rem: 1, reset: time.Second},
		{at: 500 * ms, n: 1, ok: true, rem: 0, reset: 500 * ms},
		{at: 900 * ms, n: 1, rem: 0, retry: 100 * ms, reset: 100 * ms},
		{at: time.Second, n: 3, ok: true, rem: 0, reset: time.Second},
		{at: time.Second, n: 4, rem: 0, retry: throttle.Never, reset: time.Second},
	}},
	{"double burst at the boundary", throttle.FixedWindow{Limit: 3, Window: time.Second}, []step{
		{at: 999 * ms, n: 3, ok: true, rem: 0, reset: ms},
		{at: time.Second, n: 3, ok: true, rem: 0, reset: time.Second},
	}},

	{"requests expire one by one", throttle.SlidingWindowLog{Limit: 3, Window: time.Second}, []step{
		{at: 0, n: 1, ok: true, rem: 2, reset: time.Second},
		{at: 400 * ms, n: 1, ok: true, rem: 1, reset: time.Second},
		{at: 800 * ms, n: 1, ok: true, rem: 0, reset: time.Second},
		{at: 900 * ms, n: 1, rem: 0, retry: 100 * ms, reset: 900 * ms},
		{at: time.Second, n: 1, ok: true, rem: 0, reset: time.Second},
		{at: time.Second, n: 2, rem: 0, retry: 800 * ms, reset: time.Second},
		{at: time.Second, n: 4, rem: 0, retry: throttle.Never, reset: time.Second},
	}},
	{"no burst at the boundary", throttle.SlidingWindowLog{Limit: 3, Window: time.Second}, []step{
		{at: 999 * ms, n: 3, ok: true, rem: 0, reset: time.Second},
		{at: time.Second, n: 3, rem: 0, retry: 999 * ms, reset: 999 * ms},
	}},
	{"clock going back is ignored", throttle.SlidingWindowLog{Limit: 3, Window: time.Second}, []step{
		{at: 500 * ms, n: 3, ok: true, rem: 0, reset: time.Second},
		{at: 400 * ms, n: 1, rem: 0, retry: time.Second, reset: time.Second},
	}},

	{"previous window fades", throttle.SlidingWindowCounter{Limit: 4, Window: time.Second}, []step{
		{at: 0, n: 4, ok: true, rem: 0, reset: 2 * time.Second},
		{at: 500 * ms, n: 1, rem: 0, retry: 750 * ms, reset: 1500 * ms},
		{at: 1250 * ms, n: 1, ok: true, rem: 0, reset: 1750 * ms},
		{at: 1250 * ms, n: 1, rem: 0, retry: 250 * ms, reset: 1750 * ms},
		{at: 1500 * ms, n: 1, ok: true, rem: 0, reset: 1500 * ms},
		{at: 2500 * ms, n: 0, ok: true, rem: 3, reset: 500 * ms},
		{at: 2500 * ms, n: 5, rem: 3, retry: throttle.Never, reset: 500 * ms},
	}},
	{"boundary burst is damped", throttle.SlidingWindowCounter{Limit: 4, Window: time.Second}, []step{
		{at: 999 * ms, n: 4, ok: true, rem: 0, reset: 1001 * ms},
		{at: time.Second, n: 4, rem: 0, retry: time.Second, reset: time.Second},
	}},
}

func runScenarios(t *testing.T, f Factory) {
	for _, sc := range scenarios {
		t.Run(algName(sc.alg)+"/"+sc.name, func(t *testing.T) {
			clock := throttletest.NewClock(t0)
			l := f(t, sc.alg, clock)
			for i, s := range sc.steps {
				clock.Set(t0.Add(s.at))
				got, err := l.AllowN(context.Background(), "k", s.n)
				if err != nil {
					t.Fatalf("step %d: %v", i, err)
				}
				want := throttle.Result{
					Allowed:    s.ok,
					Limit:      limitOf(sc.alg),
					Remaining:  s.rem,
					RetryAfter: s.retry,
					ResetAfter: s.reset,
					Wait:       s.wait,
				}
				if got != want {
					t.Fatalf("step %d (at %v, n=%d):\n got %+v\nwant %+v", i, s.at, s.n, got, want)
				}
			}
		})
	}
}

// configs are the algorithms the generic tests run, at a given limit. The
// rates and windows do not divide evenly on purpose.
func configs(limit int) []any {
	return []any{
		throttle.TokenBucket{Capacity: limit, Rate: throttle.PerSecond(3)},
		throttle.LeakyBucket{Capacity: limit, Rate: throttle.PerSecond(3)},
		throttle.FixedWindow{Limit: limit, Window: 700 * ms},
		throttle.SlidingWindowLog{Limit: limit, Window: 700 * ms},
		throttle.SlidingWindowCounter{Limit: limit, Window: 700 * ms},
	}
}

// runInvariants drives each algorithm with random traffic and checks the
// promises of Result: RetryAfter is exact, Remaining is exact, and the fields
// stay in range.
func runInvariants(t *testing.T, f Factory) {
	ctx := context.Background()
	for _, alg := range configs(5) {
		t.Run(algName(alg), func(t *testing.T) {
			rng := rand.New(rand.NewPCG(1, 2))
			clock := throttletest.NewClock(t0)
			l := f(t, alg, clock)
			limit := limitOf(alg)
			_, leaky := alg.(throttle.LeakyBucket)

			allow := func(n int) throttle.Result {
				t.Helper()
				r, err := l.AllowN(ctx, "k", n)
				if err != nil {
					t.Fatal(err)
				}
				check := func(ok bool, what string) {
					t.Helper()
					if !ok {
						t.Fatalf("at %v, n=%d: %s: %+v", clock.Now().Sub(t0), n, what, r)
					}
				}
				check(r.Limit == limit, "Limit")
				check(r.Remaining >= 0 && r.Remaining <= limit, "Remaining out of range")
				check(r.ResetAfter >= 0, "negative ResetAfter")
				check(r.Wait >= 0 && (leaky || r.Wait == 0), "Wait")
				switch {
				case n == 0:
					check(r.Allowed, "n=0 must be allowed")
				case r.Allowed:
					check(r.RetryAfter == 0, "allowed with RetryAfter")
				case n > limit:
					check(r.RetryAfter == throttle.Never, "n > Limit must be Never")
				default:
					check(r.RetryAfter > 0, "denied without RetryAfter")
				}
				return r
			}

			for range 3000 {
				if rng.IntN(3) > 0 {
					clock.Advance(time.Duration(rng.Int64N(int64(400 * ms))))
				}
				n := rng.IntN(limit + 2)
				r := allow(n)

				// Denied: still denied 1ns before RetryAfter, allowed at it.
				if !r.Allowed && r.RetryAfter > 0 && rng.IntN(2) == 0 {
					clock.Advance(r.RetryAfter - 1)
					if allow(n).Allowed {
						t.Fatalf("n=%d allowed before RetryAfter %v", n, r.RetryAfter)
					}
					clock.Advance(1)
					if !allow(n).Allowed {
						t.Fatalf("n=%d denied at RetryAfter %v", n, r.RetryAfter)
					}
				}

				// Remaining+1 is denied, Remaining is allowed.
				if rng.IntN(4) == 0 {
					rem := allow(0).Remaining
					if rem < limit && allow(rem+1).Allowed {
						t.Fatalf("Remaining+1 = %d allowed", rem+1)
					}
					if rem > 0 && !allow(rem).Allowed {
						t.Fatalf("Remaining = %d denied", rem)
					}
				}
			}
		})
	}
}

// runConcurrent hits one key from many goroutines with time stopped: exactly
// Limit requests may pass.
func runConcurrent(t *testing.T, f Factory) {
	const limit, workers, each = 100, 16, 25
	for _, alg := range configs(limit) {
		t.Run(algName(alg), func(t *testing.T) {
			l := f(t, alg, throttletest.NewClock(t0))
			var mu sync.Mutex
			var allowed int
			var firstErr error
			var wg sync.WaitGroup
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for range each {
						r, err := l.Allow(context.Background(), "k")
						mu.Lock()
						if err != nil && firstErr == nil {
							firstErr = err
						}
						if r.Allowed {
							allowed++
						}
						mu.Unlock()
					}
				}()
			}
			wg.Wait()
			if firstErr != nil {
				t.Fatal(firstErr)
			}
			if allowed != limit {
				t.Fatalf("allowed %d of %d requests, want %d", allowed, workers*each, limit)
			}
		})
	}
}

func runIsolation(t *testing.T, f Factory) {
	ctx := context.Background()
	for _, alg := range configs(5) {
		t.Run(algName(alg), func(t *testing.T) {
			l := f(t, alg, throttletest.NewClock(t0))
			if r, err := l.AllowN(ctx, "a", 5); err != nil || !r.Allowed {
				t.Fatalf("first burst on a: %+v, %v", r, err)
			}
			if r, err := l.Allow(ctx, "a"); err != nil || r.Allowed {
				t.Fatalf("a should be exhausted: %+v, %v", r, err)
			}
			if r, err := l.AllowN(ctx, "b", 0); err != nil || r.Remaining != 5 {
				t.Fatalf("b should be untouched: %+v, %v", r, err)
			}
		})
	}
}

func runNegativeN(t *testing.T, f Factory) {
	for _, alg := range configs(5) {
		t.Run(algName(alg), func(t *testing.T) {
			l := f(t, alg, throttletest.NewClock(t0))
			if _, err := l.AllowN(context.Background(), "k", -1); !errors.Is(err, throttle.ErrInvalidN) {
				t.Fatalf("AllowN(-1) error = %v, want ErrInvalidN", err)
			}
		})
	}
}

func algName(alg any) string {
	return strings.TrimPrefix(fmt.Sprintf("%T", alg), "throttle.")
}

func limitOf(alg any) int {
	switch a := alg.(type) {
	case throttle.TokenBucket:
		return a.Capacity
	case throttle.LeakyBucket:
		return a.Capacity
	case throttle.FixedWindow:
		return a.Limit
	case throttle.SlidingWindowLog:
		return a.Limit
	case throttle.SlidingWindowCounter:
		return a.Limit
	}
	panic(fmt.Sprintf("conformance: unknown algorithm %T", alg))
}

// Bench measures a store on its own clock (the Factory gets a nil clock)
// from GOMAXPROCS goroutines, on one hot key and spread over 10k keys. The
// configurations allow 100 requests per 100ms, so allowed and denied
// requests mix.
func Bench(b *testing.B, f Factory) {
	keys := make([]string, 10_000)
	for i := range keys {
		keys[i] = fmt.Sprintf("client-%d", i)
	}
	algs := []any{
		throttle.TokenBucket{Capacity: 100, Rate: throttle.PerSecond(1000)},
		throttle.LeakyBucket{Capacity: 100, Rate: throttle.PerSecond(1000)},
		throttle.FixedWindow{Limit: 100, Window: 100 * ms},
		throttle.SlidingWindowLog{Limit: 100, Window: 100 * ms},
		throttle.SlidingWindowCounter{Limit: 100, Window: 100 * ms},
	}
	for _, alg := range algs {
		for _, spread := range []bool{false, true} {
			name := algName(alg) + "/one-key"
			if spread {
				name = algName(alg) + "/10k-keys"
			}
			b.Run(name, func(b *testing.B) {
				l := f(b, alg, nil)
				var next atomic.Int64
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						key := "hot"
						if spread {
							key = keys[next.Add(1)%int64(len(keys))]
						}
						if _, err := l.Allow(context.Background(), key); err != nil {
							b.Error(err)
							return
						}
					}
				})
			})
		}
	}
}
