// Command throttledemo serves throttle's public visualizer: five rate
// limiting algorithms side by side, fed the same requests.
//
// Environment:
//
//	CLIENT_IP_HEADER  header with the client IP set by the edge proxy (CF-Connecting-IP)
//	TRUSTED_PROXIES   comma-separated networks allowed to set that header
//	SITE_URL          showcase site linked from the page
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/Easlkad/throttle/internal/demo"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	sessions := flag.Int("max-sessions", 500, "visitors served at once")
	flag.Parse()
	if err := run(*addr, *sessions); err != nil {
		slog.Error("throttledemo", "err", err)
		os.Exit(1)
	}
}

func run(addr string, sessions int) error {
	var trusted []netip.Prefix
	for s := range strings.SplitSeq(os.Getenv("TRUSTED_PROXIES"), ",") {
		if s = strings.TrimSpace(s); s == "" {
			continue
		}
		p, err := netip.ParsePrefix(s)
		if err != nil {
			return fmt.Errorf("TRUSTED_PROXIES: %w", err)
		}
		trusted = append(trusted, p)
	}
	header := os.Getenv("CLIENT_IP_HEADER")
	if header != "" && len(trusted) == 0 {
		slog.Warn("CLIENT_IP_HEADER is ignored without TRUSTED_PROXIES")
	}
	h := demo.New(demo.Options{ClientIPHeader: header, TrustedProxies: trusted, MaxSessions: sessions,
		SiteURL: strings.TrimSuffix(os.Getenv("SITE_URL"), "/")})
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	slog.Info("throttle demo listening", "addr", addr)
	return demo.Serve(ctx, addr, h)
}
