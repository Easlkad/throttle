// Package demo is throttle's public visualizer. Each visitor gets a private
// session in which the five algorithms receive exactly the same requests, so
// their decisions can be compared side by side. The session keeps each
// algorithm's state itself and calls the pure Step functions directly: the
// decisions are the ones every store makes, and the state can be shown.
package demo

import (
	"fmt"
	"math"
	"time"

	"github.com/Easlkad/throttle"
)

// Config is what a visitor chooses: every algorithm allows Limit requests per
// Window. The buckets hold Limit and refill or drain at Limit per Window.
type Config struct {
	Limit  int
	Window time.Duration
}

// Bounds of a visitor's Config.
const (
	MinLimit, MaxLimit   = 1, 20
	MinWindow, MaxWindow = time.Second, 30 * time.Second
)

// DefaultConfig is a new session's Config.
var DefaultConfig = Config{Limit: 10, Window: 10 * time.Second}

func (c Config) valid() bool {
	return c.Limit >= MinLimit && c.Limit <= MaxLimit && c.Window >= MinWindow && c.Window <= MaxWindow &&
		c.Window%time.Millisecond == 0
}

const (
	// historySpan is how long decisions stay on the timeline.
	historySpan = 60 * time.Second
	// maxEvents bounds a session's history whatever the traffic.
	maxEvents = 1000
	// minStreamGap bounds the steady stream to 10 requests per second.
	minStreamGap = 100 * time.Millisecond
	// streamIdle stops a stream nobody watches: the page polls several
	// times a second while it is visible.
	streamIdle = 15 * time.Second
	// maxCatchUp bounds the work one request can trigger.
	maxCatchUp = 2000
	// edgeGap is how far before and after a window boundary the edge
	// scenario sends its two bursts.
	edgeGap = 150 * time.Millisecond
)

// Algorithm indexes, in display order.
const (
	tokenBucket = iota
	leakyBucket
	fixedWindow
	slidingLog
	slidingCounter
	numAlgorithms
)

// Event is one arrival of N requests at the same instant and what each
// algorithm made of them.
type Event struct {
	Seq  int64  `json:"seq"`
	At   int64  `json:"at"` // Unix milliseconds
	N    int    `json:"n"`
	Kind string `json:"kind"` // "send", "burst", "stream" or "edge"
	// Allowed counts the requests each algorithm let through, in display
	// order. Delayed counts those of them that had to queue (LeakyBucket).
	Allowed [numAlgorithms]int `json:"allowed"`
	Delayed [numAlgorithms]int `json:"delayed"`
}

type arrival struct {
	at   int64 // Unix nanoseconds
	n    int
	kind string
}

// sim is one visitor's session: the five states, the history and the
// traffic scheduled by the stream and the edge scenario. It is not safe for
// concurrent use.
type sim struct {
	cfg Config
	tb  throttle.TokenBucket
	lb  throttle.LeakyBucket
	fw  throttle.FixedWindow
	swl throttle.SlidingWindowLog
	swc throttle.SlidingWindowCounter

	tbs  throttle.TokenBucketState
	lbs  throttle.LeakyBucketState
	fws  throttle.FixedWindowState
	swls throttle.SlidingWindowLogState
	swcs throttle.SlidingWindowCounterState

	events []Event
	seq    int64

	stream     int   // 0 (off) or a multiple of the limit rate, in percent
	streamGap  int64 // nanoseconds between stream requests
	streamNext int64
	pending    []arrival // edge scenario, in time order
	lastSeen   int64
}

func newSim(cfg Config, now int64) *sim {
	s := &sim{lastSeen: now}
	s.configure(cfg)
	return s
}

// configure resets everything with a new Config.
func (s *sim) configure(cfg Config) {
	rate := throttle.Rate{N: cfg.Limit, Per: cfg.Window}
	*s = sim{cfg: cfg, seq: s.seq, lastSeen: s.lastSeen,
		tb:  throttle.TokenBucket{Capacity: cfg.Limit, Rate: rate},
		lb:  throttle.LeakyBucket{Capacity: cfg.Limit, Rate: rate},
		fw:  throttle.FixedWindow{Limit: cfg.Limit, Window: cfg.Window},
		swl: throttle.SlidingWindowLog{Limit: cfg.Limit, Window: cfg.Window},
		swc: throttle.SlidingWindowCounter{Limit: cfg.Limit, Window: cfg.Window},
	}
}

// step applies one request of n units (n == 0 peeks) to every algorithm.
func (s *sim) step(now int64, n int) [numAlgorithms]throttle.Result {
	var r [numAlgorithms]throttle.Result
	s.tbs, r[tokenBucket] = s.tb.Step(s.tbs, now, n)
	s.lbs, r[leakyBucket] = s.lb.Step(s.lbs, now, n)
	s.fws, r[fixedWindow] = s.fw.Step(s.fws, now, n)
	s.swls, r[slidingLog] = s.swl.Step(s.swls, now, n)
	s.swcs, r[slidingCounter] = s.swc.Step(s.swcs, now, n)
	return r
}

// arrive sends n single requests at the same instant, as n clients would.
func (s *sim) arrive(a arrival) {
	s.seq++
	e := Event{Seq: s.seq, At: a.at / 1e6, N: a.n, Kind: a.kind}
	for range a.n {
		for i, r := range s.step(a.at, 1) {
			if r.Allowed {
				e.Allowed[i]++
				if r.Wait > 0 {
					e.Delayed[i]++
				}
			}
		}
	}
	s.events = append(s.events, e)
	if len(s.events) > maxEvents {
		s.events = append(s.events[:0], s.events[len(s.events)-maxEvents:]...)
	}
}

// catchUp applies the scheduled traffic due by now, in time order, then
// forgets history older than the timeline. A stream nobody has polled for a
// while stops, without sending what it would have sent meanwhile.
func (s *sim) catchUp(now int64) {
	if now-s.lastSeen > int64(streamIdle) {
		s.stream, s.pending = 0, nil
	}
	s.lastSeen = max(s.lastSeen, now)
	for range maxCatchUp {
		next, fromStream := int64(math.MaxInt64), false
		if s.stream > 0 {
			next, fromStream = s.streamNext, true
		}
		if len(s.pending) > 0 && s.pending[0].at < next {
			next, fromStream = s.pending[0].at, false
		}
		if next > now {
			break
		}
		if fromStream {
			s.arrive(arrival{at: next, n: 1, kind: "stream"})
			s.streamNext += s.streamGap
		} else {
			s.arrive(s.pending[0])
			s.pending = s.pending[1:]
		}
	}
	cut := now/1e6 - historySpan.Milliseconds()
	i := 0
	for i < len(s.events) && s.events[i].At < cut {
		i++
	}
	s.events = append(s.events[:0], s.events[i:]...)
}

// send is a visitor's request (n == 1) or burst (n == Limit), now.
func (s *sim) send(now int64, n int, kind string) {
	s.catchUp(now)
	s.arrive(arrival{at: now, n: n, kind: kind})
}

// setStream starts a steady stream at percent of the limit rate, or stops it
// (0). The first request goes out now.
func (s *sim) setStream(now int64, percent int) {
	s.catchUp(now)
	s.stream = 0
	if percent <= 0 {
		return
	}
	gap := int64(s.cfg.Window) * 100 / int64(s.cfg.Limit*percent)
	s.stream, s.streamGap, s.streamNext = percent, max(gap, int64(minStreamGap)), now
	s.catchUp(now)
}

// edge schedules a burst of Limit just before a window boundary and another
// just after it, unless one is already scheduled. It returns when the
// second burst arrives.
func (s *sim) edge(now int64) int64 {
	s.catchUp(now)
	if len(s.pending) > 0 {
		return s.pending[len(s.pending)-1].at
	}
	w := int64(s.cfg.Window)
	b := now - now%w + w // windows are aligned to the Unix epoch, as in throttle
	if b-now < 2*int64(edgeGap) {
		b += w
	}
	s.pending = []arrival{
		{at: b - int64(edgeGap), n: s.cfg.Limit, kind: "edge"},
		{at: b + int64(edgeGap), n: s.cfg.Limit, kind: "edge"},
	}
	return b + int64(edgeGap)
}

// View is one algorithm's state at the time of a Snapshot.
type View struct {
	Key  string `json:"key"`
	Name string `json:"name"`
	// Used is how much of the capacity is taken, 0 to Limit: tokens spent,
	// requests queued, or requests counted in the window.
	Used float64 `json:"used"`
	// Remaining is how many single requests would pass now.
	Remaining int `json:"remaining"`
	// RetryMs is how long until one more request can pass; 0 if it can.
	RetryMs int64 `json:"retryMs"`
	// Detail explains the state in a sentence.
	Detail string `json:"detail"`
	// WindowStart (fixed and sliding counter) is the current window's start;
	// Log (sliding log) the counted requests; both Unix milliseconds.
	WindowStart int64   `json:"windowStart,omitempty"`
	Log         []int64 `json:"log,omitempty"`
}

// Snapshot is a session's state and the events after a sequence number.
type Snapshot struct {
	Now      int64   `json:"now"` // Unix milliseconds
	Limit    int     `json:"limit"`
	WindowMs int64   `json:"windowMs"`
	SpanMs   int64   `json:"spanMs"`
	Stream   int     `json:"stream"`           // percent of the limit rate, 0 = off
	EdgeAt   int64   `json:"edgeAt,omitempty"` // when the edge scenario's last burst arrives
	Seq      int64   `json:"seq"`
	Algos    []View  `json:"algos"`
	Events   []Event `json:"events"`
}

// snapshot catches up to now and describes the session. Events with Seq
// greater than since are included.
func (s *sim) snapshot(now int64, since int64) Snapshot {
	s.catchUp(now)
	r := s.step(now, 0) // peek: brings every state to now
	w := int64(s.cfg.Window)
	iv := w / int64(s.cfg.Limit)
	L := s.cfg.Limit
	snap := Snapshot{Now: now / 1e6, Limit: L, WindowMs: w / 1e6, SpanMs: min(historySpan, max(10*time.Second, 2*s.cfg.Window)).Milliseconds(),
		Stream: s.stream, Seq: s.seq, Algos: make([]View, numAlgorithms), Events: []Event{}}
	if len(s.pending) > 0 {
		snap.EdgeAt = s.pending[len(s.pending)-1].at / 1e6
	}
	for _, e := range s.events {
		if e.Seq > since {
			snap.Events = append(snap.Events, e)
		}
	}
	for i := range snap.Algos {
		v := &snap.Algos[i]
		v.Remaining = r[i].Remaining
		if v.Remaining == 0 {
			// The peek asked for nothing; ask what one more request costs.
			v.RetryMs = ceilMs(retryOne(s, i, now))
		}
	}

	tokens := float64(s.tbs.Credit) / float64(iv)
	snap.Algos[tokenBucket] = fill(snap.Algos[tokenBucket], "token", "Token bucket", float64(L)-tokens,
		fmt.Sprintf("%s of %d tokens left; one comes back every %s. A full bucket lets a burst of %d through at once.",
			num(tokens), L, dur(iv), L))

	queued := float64(max(0, s.lbs.Drained-now)) / float64(iv)
	lbDetail := fmt.Sprintf("Queue empty. Requests leave one every %s, never faster.", dur(iv))
	if queued > 0 {
		lbDetail = fmt.Sprintf("%s of %d places in the queue taken; it empties in %s. Requests leave one every %s, never faster.",
			num(queued), L, dur(s.lbs.Drained-now), dur(iv))
	}
	snap.Algos[leakyBucket] = fill(snap.Algos[leakyBucket], "leaky", "Leaky bucket", queued, lbDetail)

	fwLeft := s.fws.Start + w - now
	v := fill(snap.Algos[fixedWindow], "fixed", "Fixed window", float64(s.fws.Count),
		fmt.Sprintf("%d of %d used in this window; the count resets to 0 in %s.", s.fws.Count, L, dur(fwLeft)))
	v.WindowStart = s.fws.Start / 1e6
	snap.Algos[fixedWindow] = v

	swlDetail := fmt.Sprintf("No requests in the last %s.", dur(w))
	if n := len(s.swls.Log); n > 0 {
		swlDetail = fmt.Sprintf("%d of %d requests in the last %s; the oldest drops out in %s. Every allowed request is remembered.",
			n, L, dur(w), dur(s.swls.Log[0]+w-now))
	}
	v = fill(snap.Algos[slidingLog], "log", "Sliding window log", float64(len(s.swls.Log)), swlDetail)
	v.Log = make([]int64, len(s.swls.Log))
	for i, t := range s.swls.Log {
		v.Log[i] = t / 1e6
	}
	snap.Algos[slidingLog] = v

	weight := float64(w-(now-s.swcs.Start)) / float64(w)
	est := float64(s.swcs.Prev)*weight + float64(s.swcs.Curr)
	v = fill(snap.Algos[slidingCounter], "counter", "Sliding window counter", est,
		fmt.Sprintf("Estimate %s of %d: previous window %d × %s still overlapping + this window %d. Two counters, no log.",
			num(est), L, s.swcs.Prev, num(weight), s.swcs.Curr))
	v.WindowStart = s.swcs.Start / 1e6
	snap.Algos[slidingCounter] = v
	return snap
}

// retryOne is how long until one more request passes in algorithm i, asked
// on a copy of its state so that nothing is consumed.
func retryOne(s *sim, i int, now int64) int64 {
	var r throttle.Result
	switch i {
	case tokenBucket:
		_, r = s.tb.Step(s.tbs, now, 1)
	case leakyBucket:
		_, r = s.lb.Step(s.lbs, now, 1)
	case fixedWindow:
		_, r = s.fw.Step(s.fws, now, 1)
	case slidingLog:
		// Step may append to the log's backing array; give it a copy.
		_, r = s.swl.Step(throttle.SlidingWindowLogState{Log: append([]int64(nil), s.swls.Log...)}, now, 1)
	case slidingCounter:
		_, r = s.swc.Step(s.swcs, now, 1)
	}
	if r.Allowed {
		return 0
	}
	return int64(r.RetryAfter)
}

func fill(v View, key, name string, used float64, detail string) View {
	v.Key, v.Name, v.Used, v.Detail = key, name, math.Round(used*1000)/1000, detail
	return v
}

func ceilMs(ns int64) int64 { return (ns + 999_999) / 1e6 }

// num formats a count with at most one decimal, rounded down so that a
// nearly full bucket does not read as full.
func num(f float64) string {
	f = math.Floor(f*10+1e-9) / 10
	if f == math.Trunc(f) {
		return fmt.Sprintf("%.0f", f)
	}
	return fmt.Sprintf("%.1f", f)
}

func dur(ns int64) string {
	d := time.Duration(ns)
	switch {
	case d <= 0:
		return "0s"
	case d < time.Second:
		return d.Round(time.Millisecond).String()
	default:
		return d.Round(100 * time.Millisecond).String()
	}
}
