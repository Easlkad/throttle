package demo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Easlkad/throttle/throttletest"
)

type client struct {
	t      *testing.T
	h      http.Handler
	cookie *http.Cookie
	ip     string
}

func (c *client) do(method, target string, form url.Values, hdr map[string]string) *httptest.ResponseRecorder {
	c.t.Helper()
	var r *http.Request
	if form != nil {
		r = httptest.NewRequest(method, target, strings.NewReader(form.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	} else {
		r = httptest.NewRequest(method, target, nil)
	}
	r.RemoteAddr = c.ip + ":5000"
	for k, v := range hdr {
		r.Header.Set(k, v)
	}
	if c.cookie != nil {
		r.AddCookie(c.cookie)
	}
	w := httptest.NewRecorder()
	c.h.ServeHTTP(w, r)
	for _, ck := range w.Result().Cookies() {
		if ck.Name == cookieName {
			c.cookie = ck
		}
	}
	return w
}

var jsonHdr = map[string]string{"Accept": "application/json"}

func (c *client) snap(w *httptest.ResponseRecorder) Snapshot {
	c.t.Helper()
	if w.Code != http.StatusOK {
		c.t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	var s Snapshot
	if err := json.Unmarshal(w.Body.Bytes(), &s); err != nil {
		c.t.Fatal(err)
	}
	return s
}

func newTestServer(t *testing.T, opts Options) (http.Handler, *throttletest.Clock) {
	clock := throttletest.NewClock(time.Unix(0, t0).Add(time.Second))
	opts.Clock = clock
	return New(opts), clock
}

func TestPageAndSession(t *testing.T) {
	h, _ := newTestServer(t, Options{SiteURL: "https://lab.example"})
	c := &client{t: t, h: h, ip: "203.0.113.7"}
	w := c.do("GET", "/", nil, nil)
	if w.Code != 200 || c.cookie == nil || !c.cookie.HttpOnly || !c.cookie.Secure || c.cookie.SameSite != http.SameSiteStrictMode {
		t.Fatalf("page %d, cookie %+v", w.Code, c.cookie)
	}
	body := w.Body.String()
	for _, want := range []string{"Five rate limiters", "Token bucket", "Sliding window counter", "https://lab.example/projects/throttle", "/static/demo.js?v="} {
		if !strings.Contains(body, want) {
			t.Errorf("page lacks %q", want)
		}
	}
	csp := w.Header().Get("Content-Security-Policy")
	if !strings.Contains(csp, "script-src 'self'") || strings.Contains(csp, "unsafe") {
		t.Errorf("CSP %q", csp)
	}
	if w.Header().Get("RateLimit-Limit") == "" {
		t.Error("the page is not rate limited")
	}

	// Same cookie, same session: a burst shows up in the next state.
	s := c.snap(c.do("POST", "/send", url.Values{"n": {"burst"}}, jsonHdr))
	if len(s.Events) != 1 || s.Events[0].N != 10 || s.Algos[0].Remaining != 0 {
		t.Fatalf("burst: %+v", s)
	}
	s = c.snap(c.do("GET", "/state?since=1", nil, nil))
	if len(s.Events) != 0 || s.Seq != 1 {
		t.Fatalf("since: %+v", s)
	}

	// Another visitor has a session of their own.
	other := &client{t: t, h: h, ip: "198.51.100.9"}
	if s := other.snap(other.do("GET", "/state", nil, nil)); s.Seq != 0 || s.Algos[0].Remaining != 10 {
		t.Fatalf("other visitor sees %+v", s)
	}
}

func TestActions(t *testing.T) {
	h, clock := newTestServer(t, Options{})
	c := &client{t: t, h: h, ip: "203.0.113.7"}
	c.do("GET", "/", nil, nil)

	// Without JavaScript the browser goes back to the page.
	if w := c.do("POST", "/send", url.Values{"n": {"one"}}, nil); w.Code != http.StatusSeeOther || w.Header().Get("Location") != "/" {
		t.Fatalf("form post: %d", w.Code)
	}
	s := c.snap(c.do("POST", "/config", url.Values{"limit": {"4"}, "window": {"2"}}, jsonHdr))
	if s.Limit != 4 || s.WindowMs != 2000 || len(s.Events) != 0 {
		t.Fatalf("config: %+v", s)
	}
	s = c.snap(c.do("POST", "/stream", url.Values{"rate": {"100"}}, jsonHdr))
	if s.Stream != 100 || len(s.Events) != 1 {
		t.Fatalf("stream: %+v", s)
	}
	clock.Advance(time.Second)
	if s = c.snap(c.do("GET", "/state", nil, nil)); len(s.Events) != 3 {
		t.Fatalf("stream after 1s: %d events", len(s.Events))
	}
	s = c.snap(c.do("POST", "/edge", url.Values{}, jsonHdr))
	if s.EdgeAt == 0 {
		t.Fatal("edge not scheduled")
	}
	s = c.snap(c.do("POST", "/reset", url.Values{}, jsonHdr))
	if s.Stream != 0 || s.EdgeAt != 0 || len(s.Events) != 0 || s.Limit != 4 {
		t.Fatalf("reset: %+v", s)
	}
	page := c.do("GET", "/", nil, nil).Body.String()
	if !strings.Contains(page, "4 requests per 2s") || !strings.Contains(page, `<option value="2" selected>`) {
		t.Error("page does not show the session's config")
	}

	for _, bad := range []struct {
		path string
		form url.Values
	}{
		{"/send", url.Values{"n": {"7"}}},
		{"/stream", url.Values{"rate": {"75"}}},
		{"/config", url.Values{"limit": {"50"}, "window": {"2"}}},
		{"/config", url.Values{"limit": {"5"}, "window": {"0"}}},
	} {
		clock.Advance(time.Second) // stay within the post limit
		if w := c.do("POST", bad.path, bad.form, jsonHdr); w.Code != http.StatusBadRequest {
			t.Errorf("%s %v: %d", bad.path, bad.form, w.Code)
		}
	}
}

func TestCrossOriginPostsRefused(t *testing.T) {
	h, _ := newTestServer(t, Options{})
	c := &client{t: t, h: h, ip: "203.0.113.7"}
	c.do("GET", "/", nil, nil)
	for _, hdr := range []map[string]string{
		{"Sec-Fetch-Site": "cross-site"},
		{"Sec-Fetch-Site": "same-site"},
		{"Origin": "https://evil.example"},
	} {
		if w := c.do("POST", "/send", url.Values{"n": {"one"}}, hdr); w.Code != http.StatusForbidden {
			t.Errorf("%v: %d", hdr, w.Code)
		}
	}
	ok := map[string]string{"Origin": "http://example.com", "Sec-Fetch-Site": "same-origin", "Accept": "application/json"}
	if w := c.do("POST", "/send", url.Values{"n": {"one"}}, ok); w.Code != 200 {
		t.Errorf("same origin: %d", w.Code)
	}
}

func TestRateLimited(t *testing.T) {
	h, clock := newTestServer(t, Options{})
	c := &client{t: t, h: h, ip: "203.0.113.7"}
	c.do("GET", "/", nil, nil)
	// Posts: a bucket of 10.
	for i := range 10 {
		if w := c.do("POST", "/send", url.Values{"n": {"one"}}, jsonHdr); w.Code != 200 {
			t.Fatalf("post %d: %d", i, w.Code)
		}
	}
	w := c.do("POST", "/send", url.Values{"n": {"one"}}, jsonHdr)
	if w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "1" || !strings.Contains(w.Body.String(), "error") {
		t.Fatalf("11th post: %d %v %s", w.Code, w.Header(), w.Body)
	}
	// Everything: a bucket of 40, 8 per second. 11 used so far.
	for range 29 {
		c.do("GET", "/state", nil, nil)
	}
	if w := c.do("GET", "/state", nil, nil); w.Code != http.StatusTooManyRequests {
		t.Fatalf("41st request: %d", w.Code)
	}
	// The health check is never limited.
	if w := c.do("GET", "/healthz", nil, nil); w.Code != 200 {
		t.Fatalf("healthz: %d", w.Code)
	}
	clock.Advance(time.Second)
	if w := c.do("GET", "/state", nil, nil); w.Code != 200 {
		t.Fatalf("after 1s: %d", w.Code)
	}
}

func TestClientIPHeaderOnlyFromTrustedProxy(t *testing.T) {
	h, _ := newTestServer(t, Options{ClientIPHeader: "CF-Connecting-IP", TrustedProxies: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}})
	// Through the proxy, two visitors with their own budgets.
	for _, ip := range []string{"203.0.113.1", "203.0.113.2"} {
		c := &client{t: t, h: h, ip: "10.1.2.3"}
		for i := range 10 {
			if w := c.do("POST", "/send", url.Values{"n": {"one"}}, map[string]string{"CF-Connecting-IP": ip}); w.Code != http.StatusSeeOther {
				t.Fatalf("%s post %d: %d", ip, i, w.Code)
			}
		}
	}
	// Not from the proxy: the header is ignored, so changing it does not
	// buy a new budget.
	c := &client{t: t, h: h, ip: "198.51.100.1"}
	for i := range 11 {
		w := c.do("POST", "/send", url.Values{"n": {"one"}}, map[string]string{"CF-Connecting-IP": "203.0.113." + string(rune('a'+i))})
		if want := http.StatusSeeOther; i == 10 {
			if w.Code != http.StatusTooManyRequests {
				t.Fatalf("spoofed header bought a new budget: %d", w.Code)
			}
		} else if w.Code != want {
			t.Fatalf("post %d: %d", i, w.Code)
		}
	}
}

func TestSessionLimits(t *testing.T) {
	h, clock := newTestServer(t, Options{MaxSessions: 2})
	// New sessions per address: 10 at once, then 10 a minute.
	c := &client{t: t, h: h, ip: "203.0.113.7"}
	for i := range 10 {
		c.cookie = nil
		if w := c.do("GET", "/state", nil, nil); w.Code != 200 && w.Code != http.StatusServiceUnavailable {
			t.Fatalf("session %d: %d", i, w.Code)
		}
	}
	c.cookie = nil
	if w := c.do("GET", "/state", nil, nil); w.Code != http.StatusTooManyRequests {
		t.Fatalf("11th new session: %d", w.Code)
	}

	// Two sessions at most: a third waits until one has been idle a minute.
	clock.Advance(2 * time.Minute)
	a := &client{t: t, h: h, ip: "198.51.100.1"}
	b := &client{t: t, h: h, ip: "198.51.100.2"}
	d := &client{t: t, h: h, ip: "198.51.100.3"}
	a.snap(a.do("GET", "/state", nil, nil))
	clock.Advance(10 * time.Second)
	b.snap(b.do("GET", "/state", nil, nil))
	w := d.do("GET", "/", nil, nil)
	if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "as many visitors") {
		t.Fatalf("third session: %d", w.Code)
	}
	clock.Advance(55 * time.Second) // a is idle for 65s, b for 55s
	d.snap(d.do("GET", "/state", nil, nil))
	// a's session made room for d, and b and d are both too recent to go.
	if w := a.do("GET", "/state", nil, nil); w.Code != http.StatusServiceUnavailable {
		t.Fatalf("evicted session: %d", w.Code)
	}
	b.snap(b.do("GET", "/state", nil, nil))
}
