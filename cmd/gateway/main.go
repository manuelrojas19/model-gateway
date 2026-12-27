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
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	s := &server.Server{
		Provider: &provider.Fake{
			Mode:      provider.Mode(*mode),
			Tokens:    []string{"The", " capital", " of", " France", " is", " Paris."},
			FailAfter: 3,
			Delay:     500 * time.Millisecond,
		},
		Log: log,
	}
	srv := &http.Server{Addr: *addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	log.Info("listening", "addr", *addr, "mode", *mode)
	if err := srv.ListenAndServe(); err != nil {
		log.Error("server stopped", "err", err)
		os.Exit(1)
	}
}
