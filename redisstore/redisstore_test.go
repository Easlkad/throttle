package redisstore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/internal/codec"
	"github.com/Easlkad/throttle/internal/conformance"
	"github.com/Easlkad/throttle/throttletest"
	"github.com/redis/go-redis/v9"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// client connects to THROTTLE_REDIS_ADDR. Without it the test is skipped;
// scripts/verify.sh sets it.
func client(t testing.TB) *redis.Client {
	t.Helper()
	addr := os.Getenv("THROTTLE_REDIS_ADDR")
	if addr == "" {
		t.Skip("THROTTLE_REDIS_ADDR not set")
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { c.Close() })
	return c
}

func newStore[S any](t testing.TB, rdb redis.Scripter, alg throttle.Algorithm[S], opts ...Option) *Store[S] {
	t.Helper()
	// Every test gets its own keys.
	opts = append([]Option{WithPrefix(t.Name() + "/")}, opts...)
	s, err := New(rdb, alg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func factory(rdb redis.Scripter) conformance.Factory {
	return func(t testing.TB, alg any, clock throttle.Clock) throttle.Limiter {
		switch a := alg.(type) {
		case throttle.TokenBucket:
			return newStore(t, rdb, a, WithClock(clock))
		case throttle.LeakyBucket:
			return newStore(t, rdb, a, WithClock(clock))
		case throttle.FixedWindow:
			return newStore(t, rdb, a, WithClock(clock))
		case throttle.SlidingWindowLog:
			return newStore(t, rdb, a, WithClock(clock))
		case throttle.SlidingWindowCounter:
			return newStore(t, rdb, a, WithClock(clock))
		}
		t.Fatalf("unknown algorithm %T", alg)
		return nil
	}
}

func TestConformance(t *testing.T) {
	conformance.Run(t, factory(client(t)))
}

// TestInstances runs several instances, each with its own client, against
// one key on the Redis clock. The rates are so slow that nothing refills
// during the test: exactly the capacity may pass.
func TestInstances(t *testing.T) {
	const capacity, instances, workers, each = 100, 4, 8, 10
	algs := []any{
		throttle.TokenBucket{Capacity: capacity, Rate: throttle.Rate{N: 1, Per: time.Hour}},
		throttle.LeakyBucket{Capacity: capacity, Rate: throttle.Rate{N: 1, Per: time.Hour}},
		throttle.SlidingWindowLog{Limit: capacity, Window: time.Hour},
	}
	for _, alg := range algs {
		t.Run(strings.TrimPrefix(fmt.Sprintf("%T", alg), "throttle."), func(t *testing.T) {
			var allowed atomic.Int64
			var wg sync.WaitGroup
			errs := make(chan error, instances*workers*each)
			for range instances {
				l := factory(client(t))(t, alg, nil)
				for range workers {
					wg.Add(1)
					go func() {
						defer wg.Done()
						for range each {
							r, err := l.Allow(context.Background(), "k")
							if err != nil {
								errs <- err
								return
							}
							if r.Allowed {
								allowed.Add(1)
							}
						}
					}()
				}
			}
			wg.Wait()
			close(errs)
			for err := range errs {
				t.Fatal(err)
			}
			if got := allowed.Load(); got != capacity {
				t.Fatalf("allowed %d of %d, want %d", got, instances*workers*each, capacity)
			}
		})
	}
}

// TestMismatch breaks the Lua step on purpose: the store must refuse to
// decide rather than return a Result that does not match what it stored.
func TestMismatch(t *testing.T) {
	src := script(codec.TokenBucket)
	broken := strings.Replace(src, "credit = credit - n * q", "credit = credit", 1)
	if broken == src {
		t.Fatal("pattern not found in the script")
	}
	s := newStore(t, client(t), throttle.TokenBucket{Capacity: 3, Rate: throttle.PerSecond(1)},
		WithClock(throttletest.NewClock(t0)))
	s.script = redis.NewScript(broken)
	if _, err := s.Allow(context.Background(), "k"); !errors.Is(err, ErrMismatch) {
		t.Fatalf("err = %v, want ErrMismatch", err)
	}
}

// TestExpiry checks that keys live until they are back to full capacity and
// no longer.
func TestExpiry(t *testing.T) {
	ctx := context.Background()
	rdb := client(t)
	clock := throttletest.NewClock(t0)
	s := newStore(t, rdb, throttle.TokenBucket{Capacity: 2, Rate: throttle.PerSecond(4)}, WithClock(clock))
	k := s.prefix + "k"

	if _, err := s.AllowN(ctx, "k", 0); err != nil {
		t.Fatal(err)
	}
	if n := rdb.Exists(ctx, k).Val(); n != 0 {
		t.Fatal("a peek at a new key stored it")
	}
	if _, err := s.AllowN(ctx, "k", 2); err != nil {
		t.Fatal(err)
	}
	// Empty bucket: full again in 500ms, kept until the next millisecond.
	if ttl := rdb.PTTL(ctx, k).Val(); ttl <= 400*time.Millisecond || ttl > 501*time.Millisecond {
		t.Fatalf("PTTL = %v, want about 500ms", ttl)
	}
	clock.Advance(500 * time.Millisecond)
	if _, err := s.AllowN(ctx, "k", 0); err != nil {
		t.Fatal(err)
	}
	if n := rdb.Exists(ctx, k).Val(); n != 0 {
		t.Fatal("a full bucket is still stored")
	}
}

func TestNewRejects(t *testing.T) {
	if _, err := New(nil, throttle.FixedWindow{Limit: 1, Window: MaxDuration + 1}); err == nil {
		t.Fatal("window over MaxDuration accepted")
	}
	if _, err := New(nil, throttle.TokenBucket{Capacity: 1 << 20, Rate: throttle.Rate{N: 1, Per: time.Hour}}); err == nil {
		t.Fatal("bucket over MaxDuration accepted")
	}
	if _, err := New(nil, throttle.FixedWindow{Limit: 1, Window: MaxDuration}); err != nil {
		t.Fatalf("window of MaxDuration rejected: %v", err)
	}
}

func BenchmarkStore(b *testing.B) {
	conformance.Bench(b, factory(client(b)))
}
