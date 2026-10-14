package throttle_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/internal/conformance"
	"github.com/Easlkad/throttle/throttletest"
)

func newMemory(t testing.TB, alg any, clock throttle.Clock) throttle.Limiter {
	switch a := alg.(type) {
	case throttle.TokenBucket:
		return throttle.NewMemory(a, throttle.WithClock(clock))
	case throttle.LeakyBucket:
		return throttle.NewMemory(a, throttle.WithClock(clock))
	case throttle.FixedWindow:
		return throttle.NewMemory(a, throttle.WithClock(clock))
	case throttle.SlidingWindowLog:
		return throttle.NewMemory(a, throttle.WithClock(clock))
	case throttle.SlidingWindowCounter:
		return throttle.NewMemory(a, throttle.WithClock(clock))
	}
	t.Fatalf("unknown algorithm %T", alg)
	return nil
}

func TestMemoryConformance(t *testing.T) {
	conformance.Run(t, newMemory)
}

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func TestMemoryDropsFullKeys(t *testing.T) {
	ctx := context.Background()
	clock := throttletest.NewClock(t0)
	m := throttle.NewMemory(throttle.TokenBucket{Capacity: 2, Rate: throttle.PerSecond(10)}, throttle.WithClock(clock))

	// A peek at a new key stores nothing.
	m.AllowN(ctx, "a", 0)
	if m.Len() != 0 {
		t.Fatalf("Len after peek = %d, want 0", m.Len())
	}
	m.Allow(ctx, "a")
	if m.Len() != 1 {
		t.Fatalf("Len = %d, want 1", m.Len())
	}
	// Once refilled, the next touch deletes the key instead of storing it.
	clock.Advance(100 * time.Millisecond)
	m.AllowN(ctx, "a", 0)
	if m.Len() != 0 {
		t.Fatalf("Len after refill = %d, want 0", m.Len())
	}
}

func TestMemorySweeps(t *testing.T) {
	ctx := context.Background()
	clock := throttletest.NewClock(t0)
	m := throttle.NewMemory(throttle.FixedWindow{Limit: 1, Window: time.Second}, throttle.WithClock(clock))

	const keys = 10000
	for i := range keys {
		m.Allow(ctx, fmt.Sprint("old", i))
	}
	if m.Len() != keys {
		t.Fatalf("Len = %d, want %d", m.Len(), keys)
	}

	// The old window ends. New traffic alone must sweep the old keys:
	// sweeps are amortized, so the store never holds much more than twice
	// the live keys.
	clock.Advance(time.Second)
	for i := range keys {
		m.Allow(ctx, fmt.Sprint("new", i))
	}
	if got := m.Len(); got > 2*keys {
		t.Fatalf("Len after new traffic = %d, want at most %d", got, 2*keys)
	}
	if got := m.Len(); got == 2*keys {
		t.Fatalf("no old key was swept")
	}

	clock.Advance(time.Second)
	m.Sweep()
	if m.Len() != 0 {
		t.Fatalf("Len after Sweep = %d, want 0", m.Len())
	}
}

func TestNewMemoryPanicsOnInvalidConfig(t *testing.T) {
	for _, tc := range []struct {
		name string
		new  func()
	}{
		{"zero capacity", func() { throttle.NewMemory(throttle.TokenBucket{Rate: throttle.PerSecond(1)}) }},
		{"zero rate", func() { throttle.NewMemory(throttle.LeakyBucket{Capacity: 1}) }},
		{"too fast", func() { throttle.NewMemory(throttle.TokenBucket{Capacity: 1, Rate: throttle.Rate{N: 2, Per: 1}}) }},
		{"overflow", func() {
			throttle.NewMemory(throttle.TokenBucket{Capacity: 1 << 62, Rate: throttle.PerMinute(1)})
		}},
		{"zero window", func() { throttle.NewMemory(throttle.FixedWindow{Limit: 1}) }},
		{"zero limit", func() { throttle.NewMemory(throttle.SlidingWindowLog{Window: time.Second}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatal("no panic")
				}
			}()
			tc.new()
		})
	}
}
