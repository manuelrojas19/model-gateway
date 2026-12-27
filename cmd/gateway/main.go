// Command gateway runs the streaming model gateway.
package main

import (
	"flag"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/manuelrojas19/model-gateway/internal/provider"
	"github.com/manuelrojas19/model-gateway/internal/server"
)

func main() {
	addr := flag.String("addr", "localhost:8080", "address to listen on")
	mode := flag.String("mode", "normal", "fake provider mode: normal, hang, fail or slow")
	var limits server.Limits
	flag.DurationVar(&limits.Body, "body", 10*time.Second, "longest time to receive the request body")
	flag.DurationVar(&limits.FirstToken, "first-token", 10*time.Second, "longest wait for the first token")
	flag.DurationVar(&limits.Idle, "idle", 15*time.Second, "longest silence between tokens")
	flag.DurationVar(&limits.Total, "total", 2*time.Minute, "longest time for the whole reply")
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	s := &server.Server{
		Provider: &provider.Fake{
			Mode:      provider.Mode(*mode),
			Tokens:    []string{"The", " capital", " of", " France", " is", " Paris."},
			FailAfter: 3,
			Delay:     500 * time.Millisecond,
		},
		Limits: limits,
		Log:    log,
	}
	srv := &http.Server{Addr: *addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	log.Info("listening", "addr", *addr, "mode", *mode)
	if err := srv.ListenAndServe(); err != nil {
		log.Error("server stopped", "err", err)
		os.Exit(1)
	}
}
