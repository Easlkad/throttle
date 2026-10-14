package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/internal/conformance"
	"github.com/Easlkad/throttle/throttletest"
	_ "github.com/jackc/pgx/v5/stdlib"
)

const table = "throttle_test"

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// openDB connects to THROTTLE_PG_DSN (Postgres 18+) and recreates the test
// table once per test binary. Without the variable the test is skipped;
// scripts/verify.sh sets it.
func openDB(t testing.TB) *sql.DB {
	t.Helper()
	dsn := os.Getenv("THROTTLE_PG_DSN")
	if dsn == "" {
		t.Skip("THROTTLE_PG_DSN not set")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	setup.Do(func() {
		ctx := context.Background()
		if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
			setupErr = err
			return
		}
		setupErr = CreateTable(ctx, db, table)
	})
	if setupErr != nil {
		t.Fatal(setupErr)
	}
	return db
}

var (
	setup    sync.Once
	setupErr error
)

func newStore[S any](t testing.TB, db DB, alg throttle.Algorithm[S], opts ...Option) *Store[S] {
	t.Helper()
	// Every test gets its own keys in the shared table.
	opts = append([]Option{WithTable(table), WithPrefix(t.Name() + "/")}, opts...)
	s, err := New(db, alg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func factory(db DB) conformance.Factory {
	return func(t testing.TB, alg any, clock throttle.Clock) throttle.Limiter {
		switch a := alg.(type) {
		case throttle.TokenBucket:
			return newStore(t, db, a, WithClock(clock))
		case throttle.LeakyBucket:
			return newStore(t, db, a, WithClock(clock))
		case throttle.FixedWindow:
			return newStore(t, db, a, WithClock(clock))
		case throttle.SlidingWindowLog:
			return newStore(t, db, a, WithClock(clock))
		case throttle.SlidingWindowCounter:
			return newStore(t, db, a, WithClock(clock))
		}
		t.Fatalf("unknown algorithm %T", alg)
		return nil
	}
}

func TestConformance(t *testing.T) {
	db := openDB(t)
	conformance.Run(t, factory(db))
}

// TestInstances runs several instances, each with its own connection pool,
// against one key on the database clock. The rates are so slow that nothing
// refills during the test: exactly the capacity may pass.
func TestInstances(t *testing.T) {
	const capacity, instances, workers, each = 100, 4, 8, 10
	algs := []any{
		throttle.TokenBucket{Capacity: capacity, Rate: throttle.Rate{N: 1, Per: time.Hour}},
		throttle.LeakyBucket{Capacity: capacity, Rate: throttle.Rate{N: 1, Per: time.Hour}},
		throttle.SlidingWindowLog{Limit: capacity, Window: time.Hour},
	}
	openDB(t)
	for _, alg := range algs {
		t.Run(strings.TrimPrefix(fmt.Sprintf("%T", alg), "throttle."), func(t *testing.T) {
			var allowed atomic.Int64
			var wg sync.WaitGroup
			errs := make(chan error, instances*workers*each)
			for range instances {
				l := factory(openDB(t))(t, alg, nil)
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

// TestMismatch breaks the SQL step on purpose: the store must refuse to
// decide rather than return a Result that does not match what it stored.
func TestMismatch(t *testing.T) {
	db := openDB(t)
	s := newStore(t, db, throttle.TokenBucket{Capacity: 3, Rate: throttle.PerSecond(1)},
		WithClock(throttletest.NewClock(t0)))
	broken := strings.Replace(s.upsert, "b.credit - i.n * i.q", "b.credit", 2)
	if broken == s.upsert {
		t.Fatal("pattern not found in the statement")
	}
	s.upsert = broken
	if _, err := s.Allow(context.Background(), "k"); !errors.Is(err, ErrMismatch) {
		t.Fatalf("err = %v, want ErrMismatch", err)
	}
}

func TestSweep(t *testing.T) {
	ctx := context.Background()
	db := openDB(t)
	// Sweep covers the whole table, so this test has one of its own.
	const own = "throttle_sweep_test"
	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+own); err != nil {
		t.Fatal(err)
	}
	if err := CreateTable(ctx, db, own); err != nil {
		t.Fatal(err)
	}
	clock := throttletest.NewClock(t0)
	s := newStore(t, db, throttle.FixedWindow{Limit: 2, Window: time.Second}, WithClock(clock), WithTable(own))

	for _, k := range []string{"a", "b", "c"} {
		if _, err := s.Allow(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.AllowN(ctx, "c", 1); err != nil {
		t.Fatal(err)
	}
	if n, err := s.Sweep(ctx); err != nil || n != 0 {
		t.Fatalf("Sweep before expiry = %d, %v; want 0", n, err)
	}
	clock.Advance(time.Second)
	if n, err := s.Sweep(ctx); err != nil || n != 3 {
		t.Fatalf("Sweep after expiry = %d, %v; want 3", n, err)
	}
	if r, err := s.AllowN(ctx, "c", 2); err != nil || !r.Allowed {
		t.Fatalf("swept key: %+v, %v; want a fresh window", r, err)
	}
}

func TestNewRejects(t *testing.T) {
	if _, err := New(nil, throttle.TokenBucket{Capacity: 1, Rate: throttle.PerSecond(1)}, WithTable("x; DROP TABLE y")); err == nil {
		t.Fatal("bad table name accepted")
	}
	if _, err := New(nil, throttle.TokenBucket{}); err == nil {
		t.Fatal("invalid algorithm accepted")
	}
}

func BenchmarkStore(b *testing.B) {
	conformance.Bench(b, factory(openDB(b)))
}
