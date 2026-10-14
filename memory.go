package throttle

import (
	"context"
	"hash/maphash"
	"sync"
)

const (
	shardCount = 64
	// minSweep is the fewest operations between two sweeps of a shard.
	minSweep = 64
)

// Memory is a Limiter that keeps per-key state in process memory. It is safe
// for concurrent use. Keys are spread over shards, each with its own lock.
//
// A key's state is dropped once it is back to full capacity (its ResetAfter
// has passed). Expired keys are swept from a shard after as many operations
// on that shard as it held keys at its last sweep, so cleanup costs O(1) per
// operation amortized, needs no background goroutine and keeps memory within
// about twice the number of live keys.
type Memory[S any] struct {
	alg    Algorithm[S]
	clock  Clock
	seed   maphash.Seed
	shards [shardCount]shard[S]
}

type shard[S any] struct {
	mu      sync.Mutex
	m       map[string]entry[S]
	ops     int // operations since the last sweep
	sweepAt int // ops that trigger the next sweep
}

type entry[S any] struct {
	state   S
	expires int64 // Unix nanoseconds after which state equals a new key's
}

// Option configures a store.
type Option func(*options)

type options struct {
	clock Clock
}

// WithClock replaces the system clock, e.g. with a fake one in tests.
func WithClock(c Clock) Option { return func(o *options) { o.clock = c } }

// NewMemory returns an in-memory Limiter for alg. It panics if alg is not
// valid; check alg.Validate() first when the configuration is user input.
func NewMemory[S any](alg Algorithm[S], opts ...Option) *Memory[S] {
	if err := alg.Validate(); err != nil {
		panic(err)
	}
	o := options{clock: SystemClock}
	for _, opt := range opts {
		opt(&o)
	}
	m := &Memory[S]{alg: alg, clock: o.clock, seed: maphash.MakeSeed()}
	for i := range m.shards {
		m.shards[i].m = make(map[string]entry[S])
		m.shards[i].sweepAt = minSweep
	}
	return m
}

func (m *Memory[S]) Allow(ctx context.Context, key string) (Result, error) {
	return m.AllowN(ctx, key, 1)
}

func (m *Memory[S]) AllowN(_ context.Context, key string, n int) (Result, error) {
	if n < 0 {
		return Result{}, ErrInvalidN
	}
	sh := &m.shards[maphash.String(m.seed, key)%shardCount]
	sh.mu.Lock()
	defer sh.mu.Unlock()

	// Read the clock under the lock so that one key sees time in order.
	now := m.clock.Now().UnixNano()
	e, ok := sh.m[key]
	if ok && now >= e.expires {
		e = entry[S]{}
	}
	state, r := m.alg.Step(e.state, now, n)
	if r.ResetAfter > 0 {
		sh.m[key] = entry[S]{state: state, expires: now + int64(r.ResetAfter)}
	} else if ok {
		delete(sh.m, key)
	}

	sh.ops++
	if sh.ops >= sh.sweepAt {
		sh.sweep(now)
	}
	return r, nil
}

// Sweep drops every expired key now. Memory sweeps by itself; Sweep is for
// tests and for freeing memory after a traffic spike.
func (m *Memory[S]) Sweep() {
	for i := range m.shards {
		sh := &m.shards[i]
		sh.mu.Lock()
		sh.sweep(m.clock.Now().UnixNano())
		sh.mu.Unlock()
	}
}

// Len is the number of keys held, including expired ones not yet swept.
func (m *Memory[S]) Len() int {
	n := 0
	for i := range m.shards {
		sh := &m.shards[i]
		sh.mu.Lock()
		n += len(sh.m)
		sh.mu.Unlock()
	}
	return n
}

func (sh *shard[S]) sweep(now int64) {
	for k, e := range sh.m {
		if now >= e.expires {
			delete(sh.m, k)
		}
	}
	sh.ops = 0
	sh.sweepAt = max(minSweep, len(sh.m))
}
