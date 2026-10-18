package throttlehttp_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/throttlehttp"
	"github.com/Easlkad/throttle/throttletest"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

var ok = http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

func get(h http.Handler, remote string, hdr ...string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.RemoteAddr = remote
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestHeadersAndDenial(t *testing.T) {
	clock := throttletest.NewClock(t0)
	l := throttle.NewMemory(throttle.TokenBucket{Capacity: 2, Rate: throttle.Rate{N: 1, Per: 1500 * time.Millisecond}},
		throttle.WithClock(clock))
	h := throttlehttp.Middleware(l)(ok)

	want := []struct {
		code                       int
		remaining, reset, retryAft string
	}{
		{200, "1", "2", ""}, // 1.5s to refill one token, rounded up
		{200, "0", "3", ""},
		{429, "0", "3", "2"}, // 1.5s rounded up
	}
	for i, w := range want {
		rec := get(h, "192.0.2.1:1234")
		hd := rec.Header()
		if rec.Code != w.code || hd.Get("RateLimit-Limit") != "2" || hd.Get("RateLimit-Remaining") != w.remaining ||
			hd.Get("RateLimit-Reset") != w.reset || hd.Get("Retry-After") != w.retryAft {
			t.Fatalf("request %d: %d %v", i, rec.Code, hd)
		}
	}
}

func TestRemoteIPKeys(t *testing.T) {
	l := throttle.NewMemory(throttle.FixedWindow{Limit: 1, Window: time.Hour})
	h := throttlehttp.Middleware(l)(ok)
	steps := []struct {
		remote string
		code   int
	}{
		{"192.0.2.1:1", 200},
		{"192.0.2.1:2", 429}, // same IP, other port
		{"192.0.2.2:1", 200},
		{"[2001:db8:1:2::1]:1", 200},
		{"[2001:db8:1:2:ffff::9]:1", 429}, // same /64
		{"[2001:db8:1:3::1]:1", 200},
		{"[::ffff:192.0.2.1]:1", 429}, // IPv4-mapped is the IPv4 address
	}
	for _, s := range steps {
		if got := get(h, s.remote).Code; got != s.code {
			t.Fatalf("%s: %d, want %d", s.remote, got, s.code)
		}
	}
}

func TestClientIP(t *testing.T) {
	key := throttlehttp.ClientIP("CF-Connecting-IP", netip.MustParsePrefix("10.0.0.0/8"))
	cases := []struct {
		remote, header, want string
	}{
		{"10.1.2.3:5", "198.51.100.7", "198.51.100.7"},   // trusted proxy
		{"10.1.2.3:5", " 198.51.100.7 ", "198.51.100.7"}, // spaces trimmed
		{"203.0.113.9:5", "198.51.100.7", "203.0.113.9"}, // untrusted peer: header ignored
		{"10.1.2.3:5", "", "10.1.2.3"},                   // no header
		{"10.1.2.3:5", "1.2.3.4, 5.6.7.8", "10.1.2.3"},   // not a single IP
		{"10.1.2.3:5", "2001:db8::1", "2001:db8::/64"},
	}
	for _, c := range cases {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = c.remote
		if c.header != "" {
			req.Header.Set("CF-Connecting-IP", c.header)
		}
		if got := key(req); got != c.want {
			t.Errorf("%s %q: key %q, want %q", c.remote, c.header, got, c.want)
		}
	}

	// No trusted networks: the header is never believed.
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "10.1.2.3:5"
	req.Header.Set("CF-Connecting-IP", "198.51.100.7")
	if got := throttlehttp.ClientIP("CF-Connecting-IP")(req); got != "10.1.2.3" {
		t.Errorf("untrusted by default: key %q", got)
	}
}

func TestClientAddr(t *testing.T) {
	addr := throttlehttp.ClientAddr("X-Real-IP", netip.MustParsePrefix("10.0.0.0/8"))
	cases := []struct {
		remote, header, want string
	}{
		{"10.1.2.3:5", "2001:db8::1", "2001:db8::1"},            // full address, not the /64
		{"10.1.2.3:5", "::ffff:198.51.100.7", "198.51.100.7"},   // unmapped
		{"[::ffff:10.1.2.3]:5", "198.51.100.7", "198.51.100.7"}, // mapped peer is still trusted
		{"203.0.113.9:5", "198.51.100.7", "203.0.113.9"},        // untrusted peer: header ignored
		{"10.1.2.3:5", "nonsense", "10.1.2.3"},                  // bad header
		{"not-an-addr", "198.51.100.7", "invalid IP"},           // unparseable peer
	}
	for _, c := range cases {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = c.remote
		req.Header.Set("X-Real-IP", c.header)
		if got := addr(req).String(); got != c.want {
			t.Errorf("%s %q: %q, want %q", c.remote, c.header, got, c.want)
		}
	}
}

func TestHeaderAndRouteKeys(t *testing.T) {
	l := throttle.NewMemory(throttle.FixedWindow{Limit: 1, Window: time.Hour})
	mux := http.NewServeMux()
	mw := throttlehttp.Middleware(l, throttlehttp.WithKey(throttlehttp.Route(throttlehttp.Header("X-API-Key", throttlehttp.RemoteIP))))
	mux.Handle("GET /a/{id}", mw(ok))
	mux.Handle("GET /b", mw(ok))

	steps := []struct {
		path, apiKey string
		code         int
	}{
		{"/a/1", "k1", 200},
		{"/a/2", "k1", 429}, // same pattern, same API key
		{"/b", "k1", 200},   // other route
		{"/a/1", "k2", 200}, // other API key
		{"/a/1", "", 200},   // no key: by IP
		{"/a/3", "", 429},
	}
	for _, s := range steps {
		req := httptest.NewRequest(http.MethodGet, s.path, nil)
		if s.apiKey != "" {
			req.Header.Set("X-API-Key", s.apiKey)
		}
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != s.code {
			t.Fatalf("%s key %q: %d, want %d", s.path, s.apiKey, rec.Code, s.code)
		}
	}
}

type failing struct{ err error }

func (f failing) Allow(ctx context.Context, key string) (throttle.Result, error) {
	return f.AllowN(ctx, key, 1)
}

func (f failing) AllowN(ctx context.Context, _ string, _ int) (throttle.Result, error) {
	if f.err != nil {
		return throttle.Result{}, f.err
	}
	<-ctx.Done() // a store that hangs until the timeout
	return throttle.Result{}, ctx.Err()
}

func TestFailOpen(t *testing.T) {
	var reported error
	h := throttlehttp.Middleware(failing{errors.New("db down")},
		throttlehttp.WithErrorHandler(func(_ *http.Request, err error) { reported = err }))(ok)
	if rec := get(h, "192.0.2.1:1"); rec.Code != 200 || rec.Header().Get("RateLimit-Limit") != "" {
		t.Fatalf("fail-open: %d %v", rec.Code, rec.Header())
	}
	if reported == nil || reported.Error() != "db down" {
		t.Fatalf("reported %v", reported)
	}
}

func TestFailClosed(t *testing.T) {
	h := throttlehttp.Middleware(failing{errors.New("db down")}, throttlehttp.WithFailClosed(),
		throttlehttp.WithErrorHandler(func(*http.Request, error) {}))(ok)
	if rec := get(h, "192.0.2.1:1"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("fail-closed: %d", rec.Code)
	}
}

func TestTimeout(t *testing.T) {
	var reported error
	h := throttlehttp.Middleware(failing{}, throttlehttp.WithTimeout(20*time.Millisecond),
		throttlehttp.WithErrorHandler(func(_ *http.Request, err error) { reported = err }))(ok)
	start := time.Now()
	if rec := get(h, "192.0.2.1:1"); rec.Code != 200 {
		t.Fatalf("timeout: %d", rec.Code)
	}
	if !errors.Is(reported, context.DeadlineExceeded) {
		t.Fatalf("reported %v", reported)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("took %v", d)
	}
}

func TestLeakyBucketWaits(t *testing.T) {
	l := throttle.NewMemory(throttle.LeakyBucket{Capacity: 3, Rate: throttle.PerSecond(20)})
	var calls atomic.Int32
	h := throttlehttp.Middleware(l)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { calls.Add(1) }))

	get(h, "192.0.2.1:1") // empty queue: no wait
	start := time.Now()
	get(h, "192.0.2.1:1") // one ahead: ~50ms
	if d := time.Since(start); d < 40*time.Millisecond {
		t.Fatalf("second request waited %v, want about 50ms", d)
	}

	// A client that leaves while queued never reaches the handler.
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
	req.RemoteAddr = "192.0.2.1:1"
	time.AfterFunc(5*time.Millisecond, cancel)
	h.ServeHTTP(httptest.NewRecorder(), req)
	if n := calls.Load(); n != 2 {
		t.Fatalf("handler ran %d times, want 2", n)
	}
}
