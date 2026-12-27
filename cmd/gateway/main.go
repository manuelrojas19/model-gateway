// Command gateway runs the streaming model gateway.
package main

import (
	"flag"
	"log/slog"
	"net/http"
	"os"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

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
	traces, err := newTracerProvider()
	if err != nil {
		log.Error("cannot set up traces", "err", err)
		os.Exit(1)
	}
	s := &server.Server{
		Provider: &provider.Fake{
			Mode:      provider.Mode(*mode),
			Tokens:    []string{"The", " capital", " of", " France", " is", " Paris."},
			FailAfter: 3,
			Delay:     500 * time.Millisecond,
		},
		Limits: limits,
		Log:    log,
		Tracer: traces.Tracer("model-gateway"),
	}
	srv := &http.Server{Addr: *addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	log.Info("listening", "addr", *addr, "mode", *mode)
	if err := srv.ListenAndServe(); err != nil {
		log.Error("server stopped", "err", err)
		os.Exit(1)
	}
}

// newTracerProvider prints each trace to standard output; logs go to standard
// error. It exports one span at a time, which is fine for a terminal. An
// exporter that uses the network needs WithBatcher and a Shutdown on exit.
func newTracerProvider() (*sdktrace.TracerProvider, error) {
	exporter, err := stdouttrace.New(stdouttrace.WithPrettyPrint())
	if err != nil {
		return nil, err
	}
	limits := sdktrace.NewSpanLimits()
	limits.AttributeValueLengthLimit = 256 // the client chooses the model name
	return sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithRawSpanLimits(limits),
		sdktrace.WithResource(resource.NewSchemaless(attribute.String("service.name", "model-gateway"))),
	), nil
}
