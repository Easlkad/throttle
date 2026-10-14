// Package codec converts algorithm state to and from a flat list of int64,
// the form the distributed stores keep it in (a Postgres bigint[] or a Redis
// string), and exposes each algorithm's numeric configuration to their
// scripts.
package codec

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Easlkad/throttle"
)

// Kind names an algorithm.
type Kind int

const (
	TokenBucket Kind = iota
	LeakyBucket
	FixedWindow
	SlidingWindowLog
	SlidingWindowCounter
)

// Codec describes one configured algorithm.
type Codec struct {
	Kind  Kind
	Limit int
	// P and Q are the configuration the scripts need: capacity and the
	// interval per event in nanoseconds for buckets, limit and window in
	// nanoseconds for windows.
	P, Q   int64
	Encode func(state any) []int64
	Decode func(vals []int64) (any, error)
}

// For returns the codec of alg, which must be one of the throttle algorithm
// values and valid.
func For(alg any) (Codec, error) {
	if v, ok := alg.(interface{ Validate() error }); ok {
		if err := v.Validate(); err != nil {
			return Codec{}, err
		}
	}
	switch a := alg.(type) {
	case throttle.TokenBucket:
		return Codec{
			Kind: TokenBucket, Limit: a.Capacity, P: int64(a.Capacity), Q: interval(a.Rate),
			Encode: func(s any) []int64 {
				st := s.(throttle.TokenBucketState)
				return []int64{st.Credit, st.Last}
			},
			Decode: fixed(2, func(v []int64) any { return throttle.TokenBucketState{Credit: v[0], Last: v[1]} }),
		}, nil
	case throttle.LeakyBucket:
		return Codec{
			Kind: LeakyBucket, Limit: a.Capacity, P: int64(a.Capacity), Q: interval(a.Rate),
			Encode: func(s any) []int64 { return []int64{s.(throttle.LeakyBucketState).Drained} },
			Decode: fixed(1, func(v []int64) any { return throttle.LeakyBucketState{Drained: v[0]} }),
		}, nil
	case throttle.FixedWindow:
		return Codec{
			Kind: FixedWindow, Limit: a.Limit, P: int64(a.Limit), Q: int64(a.Window),
			Encode: func(s any) []int64 {
				st := s.(throttle.FixedWindowState)
				return []int64{st.Start, int64(st.Count)}
			},
			Decode: fixed(2, func(v []int64) any { return throttle.FixedWindowState{Start: v[0], Count: int(v[1])} }),
		}, nil
	case throttle.SlidingWindowLog:
		return Codec{
			Kind: SlidingWindowLog, Limit: a.Limit, P: int64(a.Limit), Q: int64(a.Window),
			Encode: func(s any) []int64 { return s.(throttle.SlidingWindowLogState).Log },
			Decode: func(v []int64) (any, error) {
				if len(v) == 0 {
					return throttle.SlidingWindowLogState{}, nil
				}
				return throttle.SlidingWindowLogState{Log: v}, nil
			},
		}, nil
	case throttle.SlidingWindowCounter:
		return Codec{
			Kind: SlidingWindowCounter, Limit: a.Limit, P: int64(a.Limit), Q: int64(a.Window),
			Encode: func(s any) []int64 {
				st := s.(throttle.SlidingWindowCounterState)
				return []int64{st.Start, int64(st.Curr), int64(st.Prev)}
			},
			Decode: fixed(3, func(v []int64) any {
				return throttle.SlidingWindowCounterState{Start: v[0], Curr: int(v[1]), Prev: int(v[2])}
			}),
		}, nil
	}
	return Codec{}, fmt.Errorf("throttle: unsupported algorithm %T", alg)
}

// fixed decodes a state of exactly n values; no values is a new key.
func fixed(n int, f func([]int64) any) func([]int64) (any, error) {
	return func(v []int64) (any, error) {
		switch len(v) {
		case 0:
			return f(make([]int64, n)), nil
		case n:
			return f(v), nil
		}
		return nil, fmt.Errorf("throttle: stored state has %d values, want %d", len(v), n)
	}
}

func interval(r throttle.Rate) int64 { return int64(r.Per) / int64(r.N) }

// Parse reads a list written by Format or by Postgres (bigint[]::text): the
// numbers separated by commas, optionally inside braces. "" and "{}" are
// empty.
func Parse(s string) ([]int64, error) {
	s = strings.TrimSuffix(strings.TrimPrefix(s, "{"), "}")
	if s == "" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	vals := make([]int64, len(parts))
	for i, p := range parts {
		v, err := strconv.ParseInt(p, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("throttle: bad stored state %q: %w", s, err)
		}
		vals[i] = v
	}
	return vals, nil
}

// Format writes vals as numbers separated by commas.
func Format(vals []int64) string {
	b := make([]byte, 0, len(vals)*20)
	for i, v := range vals {
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, v, 10)
	}
	return string(b)
}
