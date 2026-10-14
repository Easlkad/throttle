// Package pgstore is a throttle.Limiter that keeps its state in Postgres, so
// that many instances of a service share one limit.
//
// Each decision is a single INSERT ... ON CONFLICT DO UPDATE statement: one
// round trip, and the row lock is held only while that statement runs. The
// statement computes the next state in SQL and returns the old one with it
// (RETURNING old/new, Postgres 18 or later). Go then runs the algorithm's own
// Step on the old state to build the Result and checks that it reaches the
// same new state as SQL; if not, AllowN returns ErrMismatch rather than a
// decision it cannot trust.
//
// Time comes from the database clock by default, so instances with skewed
// clocks still agree. The package uses database/sql and no driver: register
// one yourself, e.g. github.com/jackc/pgx/v5/stdlib.
package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"slices"

	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/internal/codec"
)

// ErrMismatch means the SQL step and the Go step disagreed about the next
// state. It points to a bug, not to bad input.
var ErrMismatch = errors.New("pgstore: SQL and Go steps disagree")

// DB is what a Store needs from a database handle; *sql.DB, *sql.Conn and
// *sql.Tx all have it.
type DB interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Store is a Postgres-backed Limiter for one algorithm. It is safe for
// concurrent use.
type Store[S any] struct {
	db     DB
	alg    throttle.Algorithm[S]
	codec  codec.Codec
	clock  throttle.Clock // nil: database clock
	prefix string
	upsert string
	sweep  string
}

// Option configures a Store.
type Option func(*options)

type options struct {
	table  string
	prefix string
	clock  throttle.Clock
}

// WithTable sets the table name (default "throttle"), optionally schema
// qualified. Create it with CreateTable or Schema.
func WithTable(name string) Option { return func(o *options) { o.table = name } }

// WithPrefix is prepended to every key. Limiters that share a table need
// distinct prefixes.
func WithPrefix(p string) Option { return func(o *options) { o.prefix = p } }

// WithClock uses c instead of the database clock, e.g. a fake one in tests.
// In production every instance would then need a well synchronised clock.
func WithClock(c throttle.Clock) Option { return func(o *options) { o.clock = c } }

var tableName = regexp.MustCompile(`^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$`)

// New returns a Store for alg. It does not touch the database.
func New[S any](db DB, alg throttle.Algorithm[S], opts ...Option) (*Store[S], error) {
	o := options{table: "throttle"}
	for _, opt := range opts {
		opt(&o)
	}
	if !tableName.MatchString(o.table) {
		return nil, fmt.Errorf("pgstore: invalid table name %q", o.table)
	}
	c, err := codec.For(alg)
	if err != nil {
		return nil, err
	}
	return &Store[S]{
		db:     db,
		alg:    alg,
		codec:  c,
		clock:  o.clock,
		prefix: o.prefix,
		upsert: upsert(o.table, c.Kind),
		sweep:  sweep(o.table),
	}, nil
}

// CreateTable creates the table if it does not exist.
func CreateTable(ctx context.Context, db DB, table string) error {
	if !tableName.MatchString(table) {
		return fmt.Errorf("pgstore: invalid table name %q", table)
	}
	_, err := db.ExecContext(ctx, Schema(table))
	return err
}

func (s *Store[S]) Allow(ctx context.Context, key string) (throttle.Result, error) {
	return s.AllowN(ctx, key, 1)
}

func (s *Store[S]) AllowN(ctx context.Context, key string, n int) (throttle.Result, error) {
	if n < 0 {
		return throttle.Result{}, throttle.ErrInvalidN
	}
	// A request over the limit is denied without consuming anything, which
	// leaves the same state as a peek. Sending 0 keeps n*interval in the SQL
	// from overflowing.
	sqlN := n
	if n > s.codec.Limit {
		sqlN = 0
	}
	var now any
	if s.clock != nil {
		now = s.clock.Now().UnixNano()
	}

	var oldText sql.NullString
	var newText string
	var at int64
	err := s.db.QueryRowContext(ctx, s.upsert, s.prefix+key, now, sqlN, s.codec.P, s.codec.Q).
		Scan(&oldText, &newText, &at)
	if err != nil {
		return throttle.Result{}, fmt.Errorf("pgstore: %w", err)
	}

	oldVals, err := codec.Parse(oldText.String)
	if err != nil {
		return throttle.Result{}, err
	}
	old, err := s.codec.Decode(oldVals)
	if err != nil {
		return throttle.Result{}, err
	}
	next, r := s.alg.Step(old.(S), at, n)
	got := s.codec.Encode(next)
	want, err := codec.Parse(newText)
	if err != nil {
		return throttle.Result{}, err
	}
	if !slices.Equal(got, want) {
		return throttle.Result{}, fmt.Errorf("%w: key %q at %d, n=%d: from %v SQL stored %v, Go %v",
			ErrMismatch, key, at, n, oldVals, want, got)
	}
	return r, nil
}

// Sweep deletes the rows of every key that is back to full capacity, for all
// prefixes in the table, and returns how many it deleted. Run it
// periodically; a swept key behaves exactly like one that was kept.
func (s *Store[S]) Sweep(ctx context.Context) (int64, error) {
	var now any
	if s.clock != nil {
		now = s.clock.Now().UnixNano()
	}
	res, err := s.db.ExecContext(ctx, s.sweep, now)
	if err != nil {
		return 0, fmt.Errorf("pgstore: %w", err)
	}
	return res.RowsAffected()
}
