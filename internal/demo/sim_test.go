package demo

import (
	"testing"
	"time"
)

// t0 is the start of a 10s window: windows are aligned to the Unix epoch.
var t0 = time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC).UnixNano()

const sec = int64(time.Second)

func last(s *sim) Event { return s.events[len(s.events)-1] }

func TestBurstAllowsWholeLimitOnce(t *testing.T) {
	s := newSim(DefaultConfig, t0)
	s.send(t0+sec, 10, "burst")
	e := last(s)
	if e.N != 10 || e.Allowed != [numAlgorithms]int{10, 10, 10, 10, 10} {
		t.Fatalf("first burst: %+v", e)
	}
	// LeakyBucket queues: the first request goes now, the other nine wait.
	if e.Delayed != [numAlgorithms]int{0, 9, 0, 0, 0} {
		t.Fatalf("delayed: %v", e.Delayed)
	}
	s.send(t0+sec+1, 1, "send")
	if e := last(s); e.Allowed != [numAlgorithms]int{} {
		t.Fatalf("over the limit: %v", e.Allowed)
	}
}

// The edge scenario is the classic weakness of fixed windows: a burst just
// before the boundary and another just after it both pass.
func TestEdgeScenario(t *testing.T) {
	s := newSim(DefaultConfig, t0)
	done := s.edge(t0 + 3*sec)
	boundary := t0 + 10*sec
	if done != boundary+int64(edgeGap) {
		t.Fatalf("edge ends at %d, want %d", done-t0, boundary+int64(edgeGap)-t0)
	}
	if again := s.edge(t0 + 4*sec); again != done {
		t.Fatal("a second edge scheduled while one is pending")
	}
	snap := s.snapshot(t0+9*sec, 0)
	if snap.EdgeAt != done/1e6 || len(snap.Events) != 0 {
		t.Fatalf("before the edge: %+v", snap)
	}
	snap = s.snapshot(done, 0)
	if len(snap.Events) != 2 || snap.EdgeAt != 0 {
		t.Fatalf("events: %+v", snap.Events)
	}
	before, after := snap.Events[0], snap.Events[1]
	if before.At != (boundary-int64(edgeGap))/1e6 || after.At != done/1e6 {
		t.Fatalf("times: %d %d", before.At, after.At)
	}
	if before.Allowed != [numAlgorithms]int{10, 10, 10, 10, 10} {
		t.Fatalf("before: %v", before.Allowed)
	}
	// 300ms later: the token bucket has refilled 0.3 tokens, the leaky
	// bucket has drained 0.3 places, the fixed window starts over, the log
	// holds all ten, and the counter weighs the previous ten at 0.985.
	if after.Allowed != [numAlgorithms]int{0, 0, 10, 0, 0} {
		t.Fatalf("after: %v", after.Allowed)
	}
}

func TestEdgeTooCloseUsesNextBoundary(t *testing.T) {
	s := newSim(DefaultConfig, t0)
	if done := s.edge(t0 + 10*sec - 200*int64(time.Millisecond)); done != t0+20*sec+int64(edgeGap) {
		t.Fatalf("edge at %d", done-t0)
	}
}

func TestStream(t *testing.T) {
	s := newSim(DefaultConfig, t0)
	s.setStream(t0, 200) // 2 per second against a limit of 1 per second
	if len(s.events) != 1 {
		t.Fatalf("the first request goes out at once: %d", len(s.events))
	}
	snap := s.snapshot(t0+10*sec, 0)
	if len(snap.Events) != 21 {
		t.Fatalf("events in 10s: %d", len(snap.Events))
	}
	for i, e := range snap.Events {
		if e.At != (t0+int64(i)*sec/2)/1e6 || e.Kind != "stream" {
			t.Fatalf("event %d at %d (%s)", i, e.At-t0/1e6, e.Kind)
		}
	}
	ok := [numAlgorithms]int{}
	for _, e := range snap.Events {
		for i := range ok {
			ok[i] += e.Allowed[i]
		}
	}
	// Token bucket: 10 at once, then 1 per second. Leaky: a queue of 10,
	// draining 1 per second. Windows: 10 per 10s window. The stream started
	// at a window's start, so the last request opens a new window: the
	// fixed window and the log let it through, while the counter still
	// weighs the full previous window at 1.
	if ok != [numAlgorithms]int{20, 20, 11, 11, 10} {
		t.Fatalf("allowed in 10s: %v", ok)
	}

	// Nobody polls for longer than streamIdle: the stream stops and sends
	// nothing for the time nobody was watching.
	seq := s.seq
	snap = s.snapshot(t0+10*sec+int64(streamIdle)+1, seq)
	if snap.Stream != 0 || len(snap.Events) != 0 {
		t.Fatalf("idle stream: %d events, stream %d", len(snap.Events), snap.Stream)
	}
	s.setStream(t0+30*sec, 50) // 0.5 per second: every 2s
	s.setStream(t0+31*sec, 0)
	if s.stream != 0 || s.seq != seq+1 {
		t.Fatalf("stopped stream: %d events", s.seq-seq)
	}
}

func TestStreamGapIsBounded(t *testing.T) {
	s := newSim(Config{Limit: 20, Window: time.Second}, t0)
	s.setStream(t0, 200)
	if s.streamGap != int64(minStreamGap) {
		t.Fatalf("gap %v", time.Duration(s.streamGap))
	}
}

func TestHistoryIsBounded(t *testing.T) {
	s := newSim(DefaultConfig, t0)
	for i := range 1500 {
		s.send(t0+int64(i)*int64(time.Millisecond), 1, "send")
	}
	if len(s.events) != maxEvents || last(s).Seq != 1500 {
		t.Fatalf("%d events, last %d", len(s.events), last(s).Seq)
	}
	s.catchUp(t0 + 2*int64(historySpan))
	if len(s.events) != 0 {
		t.Fatalf("old events kept: %d", len(s.events))
	}
}

func TestSnapshotViews(t *testing.T) {
	s := newSim(DefaultConfig, t0)
	s.send(t0+2*sec, 4, "burst")
	snap := s.snapshot(t0+4*sec, 0)
	want := []struct {
		key       string
		used      float64
		remaining int
	}{
		{"token", 2, 8},   // 4 spent, 2 refilled
		{"leaky", 2, 8},   // 4 queued, 2 drained
		{"fixed", 4, 6},   // window started at t0
		{"log", 4, 6},     // all four within 10s
		{"counter", 4, 6}, // no previous window
	}
	for i, w := range want {
		v := snap.Algos[i]
		if v.Key != w.key || v.Used != w.used || v.Remaining != w.remaining || v.RetryMs != 0 || v.Detail == "" {
			t.Errorf("%s: %+v", w.key, v)
		}
	}
	if snap.SpanMs != 20000 {
		t.Errorf("span %d", snap.SpanMs)
	}
	if snap.Algos[fixedWindow].WindowStart != t0/1e6 || len(snap.Algos[slidingLog].Log) != 4 {
		t.Errorf("marks: %+v %+v", snap.Algos[fixedWindow], snap.Algos[slidingLog])
	}

	// Next window: the counter still weighs the previous four.
	snap = s.snapshot(t0+15*sec, 0)
	if v := snap.Algos[slidingCounter]; v.Used != 2 || v.WindowStart != (t0+10*sec)/1e6 {
		t.Errorf("counter: %+v", v)
	}

	// Full: every view says when the next request passes, and asking does
	// not consume anything.
	s.send(t0+15*sec, 10, "burst")
	snap = s.snapshot(t0+15*sec, 0)
	for _, v := range snap.Algos {
		if v.Remaining != 0 || v.RetryMs <= 0 {
			t.Errorf("full %s: %+v", v.Key, v)
		}
	}
	again := s.snapshot(t0+15*sec, 0)
	for i := range again.Algos {
		if again.Algos[i].RetryMs != snap.Algos[i].RetryMs {
			t.Errorf("%s: retry moved from %d to %d", again.Algos[i].Key, snap.Algos[i].RetryMs, again.Algos[i].RetryMs)
		}
	}
}

func TestConfigureResets(t *testing.T) {
	s := newSim(DefaultConfig, t0)
	s.send(t0, 10, "burst")
	s.setStream(t0, 100)
	s.configure(Config{Limit: 3, Window: 2 * time.Second})
	if len(s.events) != 0 || s.stream != 0 || s.seq == 0 || s.tbs.Last != 0 {
		t.Fatalf("not reset: %+v", s)
	}
	s.send(t0+sec, 3, "burst")
	if e := last(s); e.Allowed != [numAlgorithms]int{3, 3, 3, 3, 3} || e.Seq <= 1 {
		t.Fatalf("after configure: %+v", e)
	}
}

func TestConfigValid(t *testing.T) {
	for _, c := range []Config{{0, time.Second}, {21, time.Second}, {5, 999 * time.Millisecond}, {5, 31 * time.Second}} {
		if c.valid() {
			t.Errorf("%+v valid", c)
		}
	}
	if !DefaultConfig.valid() || !(Config{1, time.Second}).valid() || !(Config{20, 30 * time.Second}).valid() {
		t.Error("bounds rejected")
	}
}
