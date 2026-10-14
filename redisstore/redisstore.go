// Package redisstore is a throttle.Limiter that keeps its state in Redis, so
// that many instances of a service share one limit.
//
// Each decision is one Lua script, which Redis runs atomically: one round
// trip, no locks. Like pgstore, the script computes the next state and
// returns the old one with it; Go runs the algorithm's own Step on the old
// state to build the Result and checks that it reaches the same new state,
// returning ErrMismatch otherwise. Keys expire by themselves once they are
// back to full capacity, so nothing needs sweeping.
//
// Time comes from the Redis clock by default, so instances with skewed
// clocks still agree. Lua numbers are float64, so bucket refill times and
// windows are limited to MaxDuration.
//
// This is a separate module so that the throttle module itself has no
// dependencies.
package redisstore

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/internal/codec"
	"github.com/redis/go-redis/v9"
)

// MaxDuration is the longest time a bucket may take to fill or drain
// completely, and the longest window: about 26 days. Twice that in
// nanoseconds still fits in a float64 exactly.
const MaxDuration = time.Duration(1 << 51)

// ErrMismatch means the Lua step and the Go step disagreed about the next
// state. It points to a bug, not to bad input.
var ErrMismatch = errors.New("redisstore: Lua and Go steps disagree")

// Store is a Redis-backed Limiter for one algorithm. It is safe for
// concurrent use.
type Store[S any] struct {
	rdb    redis.Scripter
	alg    throttle.Algorithm[S]
	codec  codec.Codec
	clock  throttle.Clock // nil: Redis clock
	prefix string
	script *redis.Script
}

// Option configures a Store.
type Option func(*options)

type options struct {
	prefix string
	clock  throttle.Clock
}

// WithPrefix is prepended to every key (default "throttle:"). Limiters that
// share a Redis database need distinct prefixes.
func WithPrefix(p string) Option { return func(o *options) { o.prefix = p } }

// WithClock uses c instead of the Redis clock, e.g. a fake one in tests. In
// production every instance would then need a well synchronised clock.
func WithClock(c throttle.Clock) Option { return func(o *options) { o.clock = c } }

// New returns a Store for alg. rdb is any go-redis client: *redis.Client,
// *redis.ClusterClient (each key is one slot) or a ring.
func New[S any](rdb redis.Scripter, alg throttle.Algorithm[S], opts ...Option) (*Store[S], error) {
	o := options{prefix: "throttle:"}
	for _, opt := range opts {
		opt(&o)
	}
	c, err := codec.For(alg)
	if err != nil {
		return nil, err
	}
	span := c.Q // window
	if c.Kind == codec.TokenBucket || c.Kind == codec.LeakyBucket {
		span = c.P * c.Q // capacity * interval
	}
	if span > int64(MaxDuration) {
		return nil, fmt.Errorf("redisstore: %v exceeds MaxDuration %v", time.Duration(span), MaxDuration)
	}
	return &Store[S]{
		rdb:    rdb,
		alg:    alg,
		codec:  c,
		clock:  o.clock,
		prefix: o.prefix,
		script: redis.NewScript(script(c.Kind)),
	}, nil
}

func (s *Store[S]) Allow(ctx context.Context, key string) (throttle.Result, error) {
	return s.AllowN(ctx, key, 1)
}

func (s *Store[S]) AllowN(ctx context.Context, key string, n int) (throttle.Result, error) {
	if n < 0 {
		return throttle.Result{}, throttle.ErrInvalidN
	}
	// A request over the limit is denied without consuming anything, which
	// leaves the same state as a peek.
	scriptN := n
	if n > s.codec.Limit {
		scriptN = 0
	}
	now := ""
	if s.clock != nil {
		now = strconv.FormatInt(s.clock.Now().UnixNano(), 10)
	}

	reply, err := s.script.Run(ctx, s.rdb, []string{s.prefix + key}, now, scriptN, s.codec.P, s.codec.Q).StringSlice()
	if err != nil {
		return throttle.Result{}, fmt.Errorf("redisstore: %w", err)
	}
	if len(reply) != 3 {
		return throttle.Result{}, fmt.Errorf("redisstore: script returned %d values", len(reply))
	}
	at, err := strconv.ParseInt(reply[2], 10, 64)
	if err != nil {
		return throttle.Result{}, fmt.Errorf("redisstore: bad time %q", reply[2])
	}

	oldVals, err := codec.Parse(reply[0])
	if err != nil {
		return throttle.Result{}, err
	}
	old, err := s.codec.Decode(oldVals)
	if err != nil {
		return throttle.Result{}, err
	}
	next, r := s.alg.Step(old.(S), at, n)
	got := s.codec.Encode(next)
	want, err := codec.Parse(reply[1])
	if err != nil {
		return throttle.Result{}, err
	}
	if !slices.Equal(got, want) {
		return throttle.Result{}, fmt.Errorf("%w: key %q at %d, n=%d: from %v Lua stored %v, Go %v",
			ErrMismatch, key, at, n, oldVals, want, got)
	}
	return r, nil
}
