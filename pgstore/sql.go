package pgstore

import (
	"fmt"
	"strings"

	"github.com/Easlkad/throttle/internal/codec"
)

// Each fragment is one algorithm's Step written in SQL: from the state {s} at
// time {t} it computes the next state and the time the key is back to full
// capacity, its expiry. It mirrors the Go Step line by line; Go then runs the
// real Step on the old state and checks that both agree. Only the parts that
// change the state are here: the Result is computed in Go.
//
// Parameters: $3 n (never more than the limit), $4 p and $5 q as in
// codec.Codec. Each LATERAL step names the variables of the Go code.
var fragments = map[codec.Kind]string{
	codec.TokenBucket: `
SELECT ARRAY[c.credit, b.now] AS state, b.now + i.p * i.q - c.credit AS expires
FROM ` + inputs + `,
LATERAL (SELECT coalesce(i.s[2], 0) = 0 AS fresh) a,
LATERAL (SELECT CASE WHEN a.fresh THEN i.t ELSE greatest(i.t, i.s[2]) END AS now,
                CASE WHEN a.fresh THEN i.p * i.q
                     ELSE least(i.p * i.q, i.s[1] + (greatest(i.t, i.s[2]) - i.s[2])) END AS credit) b,
LATERAL (SELECT CASE WHEN b.credit >= i.n * i.q THEN b.credit - i.n * i.q ELSE b.credit END AS credit) c`,

	codec.LeakyBucket: `
SELECT ARRAY[i.t + b.backlog] AS state, i.t + b.backlog AS expires
FROM ` + inputs + `,
LATERAL (SELECT greatest(0, coalesce(i.s[1], 0) - i.t) AS backlog) a,
LATERAL (SELECT CASE WHEN a.backlog + i.n * i.q <= i.p * i.q THEN a.backlog + i.n * i.q
                ELSE a.backlog END AS backlog) b`,

	codec.FixedWindow: `
SELECT ARRAY[b.start, c.count] AS state, CASE WHEN c.count > 0 THEN b.start + i.q ELSE 0 END AS expires
FROM ` + inputs + `,
LATERAL (SELECT ` + windowStart + ` AS ws, coalesce(i.s[1], 0) AS s0) a,
LATERAL (SELECT CASE WHEN a.ws <= a.s0 THEN a.s0 ELSE a.ws END AS start,
                CASE WHEN a.ws <= a.s0 THEN coalesce(i.s[2], 0) ELSE 0 END AS count) b,
LATERAL (SELECT CASE WHEN b.count + i.n <= i.p THEN b.count + i.n ELSE b.count END AS count) c`,

	codec.SlidingWindowLog: `
SELECT c.log AS state, CASE WHEN cardinality(c.log) > 0 THEN c.log[cardinality(c.log)] + i.q ELSE 0 END AS expires
FROM ` + inputs + `,
LATERAL (SELECT greatest(i.t, coalesce(i.s[cardinality(i.s)], i.t)) AS now) a,
LATERAL (SELECT ARRAY(SELECT x FROM unnest(i.s) WITH ORDINALITY u(x, o) WHERE x > a.now - i.q ORDER BY o) AS log) b,
LATERAL (SELECT CASE WHEN cardinality(b.log) + i.n <= i.p THEN b.log || array_fill(a.now, ARRAY[i.n::int])
                ELSE b.log END AS log) c`,

	// The estimate is float8, evaluated in the same order as the Go float64
	// expression, so both round the same way.
	codec.SlidingWindowCounter: `
SELECT ARRAY[b.start, d.curr, c.prev] AS state,
       CASE WHEN d.curr > 0 THEN b.start + 2 * i.q WHEN c.prev > 0 THEN b.start + i.q ELSE 0 END AS expires
FROM ` + inputs + `,
LATERAL (SELECT ` + windowStart + ` AS ws, coalesce(i.s[1], 0) AS s0) a,
LATERAL (SELECT greatest(a.ws, a.s0) AS start, CASE WHEN a.ws < a.s0 THEN a.s0 ELSE i.t END AS now) b,
LATERAL (SELECT CASE b.start WHEN a.s0 THEN coalesce(i.s[3], 0) WHEN a.s0 + i.q THEN coalesce(i.s[2], 0) ELSE 0 END AS prev,
                CASE b.start WHEN a.s0 THEN coalesce(i.s[2], 0) ELSE 0 END AS curr) c,
LATERAL (SELECT CASE WHEN c.prev::float8 * (i.q - (b.now - b.start))::float8 / i.q::float8
                          + c.curr::float8 + i.n::float8 <= i.p::float8
                THEN c.curr + i.n ELSE c.curr END AS curr) d`,
}

const (
	inputs      = `(SELECT {s} AS s, {t} AS t, $3::bigint AS n, $4::bigint AS p, $5::bigint AS q) i`
	windowStart = `i.t - CASE WHEN mod(i.t, i.q) < 0 THEN mod(i.t, i.q) + i.q ELSE mod(i.t, i.q) END`
	// dbNow is the database clock in Unix nanoseconds (microsecond
	// precision). clock_timestamp, not now(): the time of this statement, not
	// of the transaction it runs in.
	dbNow = `(extract(epoch FROM clock_timestamp()) * 1000000000)::bigint`
)

// upsert runs the fragment of kind atomically for one key: $1 key, $2 the
// time in Unix nanoseconds or NULL for the database clock. A new key takes
// the INSERT branch with an empty state; an existing one is locked and takes
// the DO UPDATE branch with its stored state. It returns the old state (NULL
// for a new key), the new state and the time used.
func upsert(table string, kind codec.Kind) string {
	frag := func(s, t string) string {
		return strings.NewReplacer("{s}", s, "{t}", t).Replace(fragments[kind])
	}
	return fmt.Sprintf(`INSERT INTO %[1]s AS r (key, state, expires, touched)
SELECT $1, x.state, x.expires, tt.t
FROM (SELECT coalesce($2::bigint, %[2]s) AS t) tt,
LATERAL (%[3]s) x
ON CONFLICT (key) DO UPDATE SET (state, expires, touched) =
(SELECT x.state, x.expires, EXCLUDED.touched FROM (%[4]s) x)
RETURNING old.state::text, new.state::text, new.touched`,
		table, dbNow, frag(`'{}'::bigint[]`, "tt.t"), frag("r.state", "EXCLUDED.touched"))
}

func sweep(table string) string {
	return fmt.Sprintf(`DELETE FROM %s WHERE expires <= coalesce($1::bigint, %s)`, table, dbNow)
}

// Schema is the table a Store keeps its state in. It is UNLOGGED: rate limit
// state is short-lived, so it skips the write-ahead log, which makes writes
// much cheaper, at the price of being emptied after a crash (every key starts
// at full capacity again). There is no index on expires: every request
// rewrites it, and an index would stop Postgres from updating the row in
// place (a HOT update). The fill factor leaves room in each page for those
// updates. Sweep scans the table instead.
func Schema(table string) string {
	return fmt.Sprintf(`CREATE UNLOGGED TABLE IF NOT EXISTS %s (
	key     text PRIMARY KEY,
	state   bigint[] NOT NULL,
	expires bigint NOT NULL,
	touched bigint NOT NULL
) WITH (fillfactor = 70)`, table)
}
