package throttle_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/throttle"
)

// benchConfigs allow 100 requests per 100ms, so benchmarks mix allowed and
// denied requests.
var benchConfigs = []any{
	throttle.TokenBucket{Capacity: 100, Rate: throttle.PerSecond(1000)},
	throttle.LeakyBucket{Capacity: 100, Rate: throttle.PerSecond(1000)},
	throttle.FixedWindow{Limit: 100, Window: 100 * time.Millisecond},
	throttle.SlidingWindowLog{Limit: 100, Window: 100 * time.Millisecond},
	throttle.SlidingWindowCounter{Limit: 100, Window: 100 * time.Millisecond},
}

func name(alg any) string { return fmt.Sprintf("%T", alg)[len("throttle."):] }

// BenchmarkStep measures the algorithm alone: no store, no lock, no clock.
// Time moves 100µs per request, so half of the requests are denied.
func BenchmarkStep(b *testing.B) {
	for _, alg := range benchConfigs {
		b.Run(name(alg), func(b *testing.B) {
			switch a := alg.(type) {
			case throttle.TokenBucket:
				benchStep(b, a)
			case throttle.LeakyBucket:
				benchStep(b, a)
			case throttle.FixedWindow:
				benchStep(b, a)
			case throttle.SlidingWindowLog:
				benchStep(b, a)
			case throttle.SlidingWindowCounter:
				benchStep(b, a)
			}
		})
	}
}

func benchStep[S any](b *testing.B, alg throttle.Algorithm[S]) {
	var s S
	now := t0.UnixNano()
	b.ReportAllocs()
	for b.Loop() {
		now += int64(100 * time.Microsecond)
		s, _ = alg.Step(s, now, 1)
	}
}

// BenchmarkMemory measures Memory with the real clock from all CPUs, on one
// hot key and on 100k keys.
func BenchmarkMemory(b *testing.B) {
	keys := make([]string, 100_000)
	for i := range keys {
		keys[i] = fmt.Sprintf("client-%d", i)
	}
	ctx := context.Background()
	for _, alg := range benchConfigs {
		b.Run(name(alg)+"/one-key", func(b *testing.B) {
			l := newMemory(nil, alg, throttle.SystemClock)
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					l.Allow(ctx, "hot")
				}
			})
		})
		b.Run(name(alg)+"/many-keys", func(b *testing.B) {
			l := newMemory(nil, alg, throttle.SystemClock)
			var next atomic.Uint64
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				i := next.Add(7919) // each goroutine starts elsewhere
				for pb.Next() {
					i++
					l.Allow(ctx, keys[i%uint64(len(keys))])
				}
			})
		})
	}
}
