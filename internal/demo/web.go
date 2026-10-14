package demo

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"html/template"
	"io/fs"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Easlkad/throttle"
	"github.com/Easlkad/throttle/throttlehttp"
)

//go:embed templates/page.html
var pageHTML string

//go:embed static
var staticFS embed.FS

// Options configure the demo. The zero value is usable.
type Options struct {
	// Clock is the time source; nil is the system clock.
	Clock throttle.Clock
	// ClientIPHeader is the header in which the edge proxy passes the
	// client's IP (CF-Connecting-IP). It is read only from requests whose
	// peer is in TrustedProxies.
	ClientIPHeader string
	TrustedProxies []netip.Prefix
	// MaxSessions bounds the visitors served at once (default 500).
	MaxSessions int
	// SiteURL, when set, is linked from the page (the showcase site).
	SiteURL string
	// Logger reports failures; nil is slog.Default(). Client IPs are never
	// logged.
	Logger *slog.Logger
}

const (
	cookieName = "throttle_demo"
	// sessionIdle forgets a session nobody has used for this long.
	sessionIdle = 10 * time.Minute
	// evictIdle is how idle a session must be to make room for a new one.
	evictIdle = time.Minute
)

var sessionID = regexp.MustCompile(`^[0-9a-f]{32}$`)

type session struct {
	mu   sync.Mutex
	sim  *sim
	used time.Time
}

type server struct {
	opts  Options
	clock throttle.Clock
	log   *slog.Logger
	page  *template.Template

	mu       sync.Mutex
	sessions map[string]*session

	newSessions throttle.Limiter // per client IP
	clientKey   throttlehttp.KeyFunc
}

// New returns the demo's handler. It limits its own traffic with throttle:
// every request per client IP with a token bucket, form posts and new
// sessions more tightly.
func New(opts Options) http.Handler {
	if opts.Clock == nil {
		opts.Clock = throttle.SystemClock
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.MaxSessions <= 0 {
		opts.MaxSessions = 500
	}
	s := &server{opts: opts, clock: opts.Clock, log: opts.Logger, sessions: map[string]*session{},
		clientKey: throttlehttp.RemoteIP}
	if opts.ClientIPHeader != "" && len(opts.TrustedProxies) > 0 {
		s.clientKey = throttlehttp.ClientIP(opts.ClientIPHeader, opts.TrustedProxies...)
	}
	clock := throttle.WithClock(opts.Clock)
	s.newSessions = throttle.NewMemory(throttle.TokenBucket{Capacity: 10, Rate: throttle.PerMinute(10)}, clock)

	static, _ := fs.Sub(staticFS, "static")
	versions := map[string]string{}
	_ = fs.WalkDir(static, ".", func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			b, _ := fs.ReadFile(static, p)
			sum := sha256.Sum256(b)
			versions[p] = hex.EncodeToString(sum[:4])
		}
		return nil
	})
	s.page = template.Must(template.New("page").Funcs(template.FuncMap{
		"asset": func(name string) string { return "/static/" + name + "?v=" + versions[name] },
		"div":   func(a, b int64) int64 { return a / b },
	}).Parse(pageHTML))

	// Polling takes about four requests a second per open page.
	all := throttlehttp.Middleware(
		throttle.NewMemory(throttle.TokenBucket{Capacity: 40, Rate: throttle.PerSecond(8)}, clock),
		throttlehttp.WithKey(s.clientKey), throttlehttp.WithDeniedHandler(http.HandlerFunc(tooMany)))
	posts := throttlehttp.Middleware(
		throttle.NewMemory(throttle.TokenBucket{Capacity: 10, Rate: throttle.PerSecond(2)}, clock),
		throttlehttp.WithKey(s.clientKey), throttlehttp.WithDeniedHandler(http.HandlerFunc(tooMany)))

	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	files := http.StripPrefix("/static/", http.FileServerFS(static))
	mux.Handle("GET /static/", all(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "public, max-age=86400")
		files.ServeHTTP(w, r)
	})))
	mux.Handle("GET /{$}", all(http.HandlerFunc(s.index)))
	mux.Handle("GET /state", all(http.HandlerFunc(s.state)))
	mux.Handle("POST /send", all(posts(s.action(s.send))))
	mux.Handle("POST /stream", all(posts(s.action(s.stream))))
	mux.Handle("POST /edge", all(posts(s.action(s.edge))))
	mux.Handle("POST /config", all(posts(s.action(s.config))))
	mux.Handle("POST /reset", all(posts(s.action(s.reset))))
	return secure(mux)
}

// secure sets a strict Content-Security-Policy and refuses cross-origin
// posts: browsers send Sec-Fetch-Site, and Origin on every POST.
func secure(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; "+
			"connect-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "no-referrer")
		if r.Method == http.MethodPost && !sameOrigin(r) {
			http.Error(w, "cross-origin request refused", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func sameOrigin(r *http.Request) bool {
	switch r.Header.Get("Sec-Fetch-Site") {
	case "", "same-origin", "none":
	default:
		return false
	}
	o := r.Header.Get("Origin")
	if o == "" {
		return true // not a browser, or an old one: the cookie is SameSite=Strict
	}
	u, err := url.Parse(o)
	return err == nil && u.Host == r.Host
}

func tooMany(w http.ResponseWriter, r *http.Request) {
	if wantsJSON(r) {
		writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "Too many requests. This demo limits itself with throttle."})
		return
	}
	http.Error(w, "Too many requests. This demo limits itself with throttle; try again in a few seconds.", http.StatusTooManyRequests)
}

func wantsJSON(r *http.Request) bool {
	return strings.Contains(r.Header.Get("Accept"), "application/json")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *server) now() int64 { return s.clock.Now().UnixNano() }

var errBusy = &httpError{http.StatusServiceUnavailable, "The demo is serving as many visitors as it can. Please try again in a minute."}
var errNewSessions = &httpError{http.StatusTooManyRequests, "Too many new sessions from your address. Please try again in a minute."}

type httpError struct {
	code int
	msg  string
}

func (e *httpError) Error() string { return e.msg }

// session returns the visitor's session, starting one if the cookie names
// none that is still kept.
func (s *server) session(w http.ResponseWriter, r *http.Request) (*session, *httpError) {
	now := s.clock.Now()
	if c, err := r.Cookie(cookieName); err == nil && sessionID.MatchString(c.Value) {
		s.mu.Lock()
		sess := s.sessions[c.Value]
		if sess != nil {
			sess.used = now
		}
		s.mu.Unlock()
		if sess != nil {
			return sess, nil
		}
	}
	if res, err := s.newSessions.Allow(r.Context(), s.clientKey(r)); err != nil || !res.Allowed {
		return nil, errNewSessions
	}
	var b [16]byte
	_, _ = rand.Read(b[:])
	id := hex.EncodeToString(b[:])
	sess := &session{sim: newSim(DefaultConfig, now.UnixNano()), used: now}

	s.mu.Lock()
	defer s.mu.Unlock()
	var oldest string
	for k, v := range s.sessions {
		if now.Sub(v.used) > sessionIdle {
			delete(s.sessions, k)
		} else if oldest == "" || v.used.Before(s.sessions[oldest].used) {
			oldest = k
		}
	}
	if len(s.sessions) >= s.opts.MaxSessions {
		if oldest == "" || now.Sub(s.sessions[oldest].used) < evictIdle {
			return nil, errBusy
		}
		delete(s.sessions, oldest)
	}
	s.sessions[id] = sess
	http.SetCookie(w, &http.Cookie{Name: cookieName, Value: id, Path: "/", HttpOnly: true, Secure: true,
		SameSite: http.SameSiteStrictMode, MaxAge: int(sessionIdle.Seconds())})
	return sess, nil
}

type pageData struct {
	Snapshot
	Config  Config
	Streams []int
	Limits  []int
	Windows []int
	SiteURL string
	Error   string
}

func (s *server) index(w http.ResponseWriter, r *http.Request) {
	data := pageData{Streams: []int{0, 50, 100, 200}, Windows: []int{1, 2, 5, 10, 20, 30}, SiteURL: s.opts.SiteURL}
	for i := MinLimit; i <= MaxLimit; i++ {
		data.Limits = append(data.Limits, i)
	}
	code := http.StatusOK
	sess, herr := s.session(w, r)
	if herr != nil {
		code, data.Error = herr.code, herr.msg
		data.Config, data.Snapshot = DefaultConfig, newSim(DefaultConfig, s.now()).snapshot(s.now(), 0)
	} else {
		sess.mu.Lock()
		data.Config, data.Snapshot = sess.sim.cfg, sess.sim.snapshot(s.now(), 0)
		sess.mu.Unlock()
	}
	var buf strings.Builder
	if err := s.page.Execute(&buf, data); err != nil {
		s.log.Error("demo: page", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_, _ = w.Write([]byte(buf.String()))
}

func (s *server) state(w http.ResponseWriter, r *http.Request) {
	sess, herr := s.session(w, r)
	if herr != nil {
		writeJSON(w, herr.code, map[string]string{"error": herr.msg})
		return
	}
	since, _ := strconv.ParseInt(r.URL.Query().Get("since"), 10, 64)
	sess.mu.Lock()
	snap := sess.sim.snapshot(s.now(), since)
	sess.mu.Unlock()
	writeJSON(w, http.StatusOK, snap)
}

// action runs a form post on the visitor's session. Scripts ask for JSON
// and get the new state; a browser without JavaScript is sent back to the
// page.
func (s *server) action(f func(*sim, int64, *http.Request) bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		sess, herr := s.session(w, r)
		if herr != nil {
			if wantsJSON(r) {
				writeJSON(w, herr.code, map[string]string{"error": herr.msg})
			} else {
				http.Error(w, herr.msg, herr.code)
			}
			return
		}
		since, _ := strconv.ParseInt(r.PostFormValue("since"), 10, 64)
		sess.mu.Lock()
		now := s.now()
		ok := f(sess.sim, now, r)
		snap := sess.sim.snapshot(now, since)
		sess.mu.Unlock()
		if !ok {
			if wantsJSON(r) {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid value"})
			} else {
				http.Error(w, "invalid value", http.StatusBadRequest)
			}
			return
		}
		if wantsJSON(r) {
			writeJSON(w, http.StatusOK, snap)
			return
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
	}
}

func (s *server) send(sm *sim, now int64, r *http.Request) bool {
	switch r.PostFormValue("n") {
	case "one":
		sm.send(now, 1, "send")
	case "burst":
		sm.send(now, sm.cfg.Limit, "burst")
	default:
		return false
	}
	return true
}

func (s *server) stream(sm *sim, now int64, r *http.Request) bool {
	p, err := strconv.Atoi(r.PostFormValue("rate"))
	if err != nil || (p != 0 && p != 50 && p != 100 && p != 200) {
		return false
	}
	sm.setStream(now, p)
	return true
}

func (s *server) edge(sm *sim, now int64, _ *http.Request) bool {
	sm.edge(now)
	return true
}

func (s *server) config(sm *sim, now int64, r *http.Request) bool {
	limit, err1 := strconv.Atoi(r.PostFormValue("limit"))
	secs, err2 := strconv.Atoi(r.PostFormValue("window"))
	c := Config{Limit: limit, Window: time.Duration(secs) * time.Second}
	if err1 != nil || err2 != nil || !c.valid() {
		return false
	}
	sm.catchUp(now)
	sm.configure(c)
	return true
}

func (s *server) reset(sm *sim, now int64, _ *http.Request) bool {
	sm.catchUp(now)
	sm.configure(sm.cfg)
	return true
}

// Serve runs the demo on addr until ctx ends, then shuts down gracefully.
func Serve(ctx context.Context, addr string, h http.Handler) error {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 16 << 10}
	go func() {
		<-ctx.Done()
		shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		_ = srv.Shutdown(shutdown)
	}()
	err := srv.ListenAndServe()
	if err == http.ErrServerClosed {
		err = nil
	}
	return err
}
