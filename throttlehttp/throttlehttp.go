// Package throttlehttp is net/http middleware for a throttle.Limiter.
//
// Every response carries RateLimit-Limit, RateLimit-Remaining and
// RateLimit-Reset (seconds until the key is back to full capacity). A denied
// request gets 429 Too Many Requests with Retry-After. A request allowed by a
// LeakyBucket waits its turn before it reaches the handler.
//
// If the limiter fails (a store error or the timeout), the request is let
// through by default and the error is reported: a database outage should not
// become an outage of the service. WithFailClosed answers 503 instead.
package throttlehttp

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/Easlkad/throttle"
)

// KeyFunc picks the key a request is limited by.
type KeyFunc func(r *http.Request) string

// RemoteIP keys by the address of the peer that opened the connection. Use it
// when clients connect directly; behind a proxy every request would share the
// proxy's address, see ClientIP. IPv6 addresses are keyed by their /64
// network, which a single client usually owns whole.
func RemoteIP(r *http.Request) string {
	if ap, err := netip.ParseAddrPort(r.RemoteAddr); err == nil {
		return ipKey(ap.Addr())
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// ClientIP keys by the client address a proxy put in header (e.g.
// "CF-Connecting-IP"), but only for requests whose peer is inside one of the
// trusted networks; anyone else could set the header to whatever they like.
// Without trusted networks the header is never used. If the header is
// missing or not a single IP, it falls back to RemoteIP.
func ClientIP(header string, trusted ...netip.Prefix) KeyFunc {
	addr := ClientAddr(header, trusted...)
	return func(r *http.Request) string {
		if ip := addr(r); ip.IsValid() {
			return ipKey(ip)
		}
		return RemoteIP(r)
	}
}

// ClientAddr resolves the client the way ClientIP does but returns the full
// address rather than a key, for a proxy that passes it on upstream. It
// returns the zero Addr when the peer address cannot be parsed.
func ClientAddr(header string, trusted ...netip.Prefix) func(r *http.Request) netip.Addr {
	return func(r *http.Request) netip.Addr {
		ap, err := netip.ParseAddrPort(r.RemoteAddr)
		if err != nil {
			return netip.Addr{}
		}
		peer := ap.Addr().Unmap()
		if !contains(trusted, peer) {
			return peer
		}
		ip, err := netip.ParseAddr(strings.TrimSpace(r.Header.Get(header)))
		if err != nil {
			return peer
		}
		return ip.Unmap()
	}
}

// Header keys by the value of a request header, such as an API key. Requests
// without it are keyed by fallback.
func Header(name string, fallback KeyFunc) KeyFunc {
	return func(r *http.Request) string {
		if v := r.Header.Get(name); v != "" {
			return "h:" + v
		}
		return fallback(r)
	}
}

// Route gives every route its own limit: the key of k plus the ServeMux
// pattern that matched, or the path when there is none. A pattern is only
// known when the middleware wraps the handler inside the mux. Keying by raw
// path lets a client create a new key per URL, so prefer patterns.
func Route(k KeyFunc) KeyFunc {
	return func(r *http.Request) string {
		route := r.Pattern
		if route == "" {
			route = r.URL.Path
		}
		return k(r) + " " + route
	}
}

func ipKey(ip netip.Addr) string {
	ip = ip.Unmap()
	if ip.Is6() {
		p, _ := ip.Prefix(64)
		return p.String()
	}
	return ip.String()
}

func contains(nets []netip.Prefix, ip netip.Addr) bool {
	for _, n := range nets {
		if n.Contains(ip) {
			return true
		}
	}
	return false
}

// Option configures the middleware.
type Option func(*config)

type config struct {
	key        KeyFunc
	failClosed bool
	onError    func(*http.Request, error)
	timeout    time.Duration
	denied     http.Handler
}

// WithKey sets how requests are keyed. The default is RemoteIP.
func WithKey(k KeyFunc) Option { return func(c *config) { c.key = k } }

// WithFailClosed answers 503 when the limiter fails, instead of letting the
// request through.
func WithFailClosed() Option { return func(c *config) { c.failClosed = true } }

// WithErrorHandler is called when the limiter fails. The default logs a
// warning with slog.
func WithErrorHandler(f func(*http.Request, error)) Option {
	return func(c *config) { c.onError = f }
}

// WithTimeout bounds each limiter call (default 200ms; 0 for none), so that a
// slow store cannot hold requests up.
func WithTimeout(d time.Duration) Option { return func(c *config) { c.timeout = d } }

// WithDeniedHandler writes the 429 response. The rate limit headers are
// already set when it runs. The default writes a short plain text body.
func WithDeniedHandler(h http.Handler) Option { return func(c *config) { c.denied = h } }

// Middleware limits requests with l.
func Middleware(l throttle.Limiter, opts ...Option) func(http.Handler) http.Handler {
	c := config{
		key:     RemoteIP,
		timeout: 200 * time.Millisecond,
		onError: func(r *http.Request, err error) {
			slog.WarnContext(r.Context(), "throttle: limiter failed", "err", err)
		},
		denied: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, http.StatusText(http.StatusTooManyRequests), http.StatusTooManyRequests)
		}),
	}
	for _, opt := range opts {
		opt(&c)
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := r.Context(), context.CancelFunc(func() {})
			if c.timeout > 0 {
				ctx, cancel = context.WithTimeout(ctx, c.timeout)
			}
			res, err := l.Allow(ctx, c.key(r))
			cancel()
			if err != nil {
				c.onError(r, err)
				if c.failClosed {
					http.Error(w, http.StatusText(http.StatusServiceUnavailable), http.StatusServiceUnavailable)
					return
				}
				next.ServeHTTP(w, r)
				return
			}

			h := w.Header()
			h.Set("RateLimit-Limit", strconv.Itoa(res.Limit))
			h.Set("RateLimit-Remaining", strconv.Itoa(res.Remaining))
			h.Set("RateLimit-Reset", seconds(res.ResetAfter))
			if !res.Allowed {
				if res.RetryAfter > 0 {
					h.Set("Retry-After", seconds(res.RetryAfter))
				}
				c.denied.ServeHTTP(w, r)
				return
			}
			if res.Wait > 0 {
				t := time.NewTimer(res.Wait)
				defer t.Stop()
				select {
				case <-t.C:
				case <-r.Context().Done():
					return // the client is gone
				}
			}
			next.ServeHTTP(w, r)
		})
	}
}

// seconds rounds d up to whole seconds: waiting less than RetryAfter would
// be denied again.
func seconds(d time.Duration) string {
	return strconv.FormatInt(int64((d+time.Second-1)/time.Second), 10)
}
