package server

import (
	"context"
	"errors"
	"net/http"
	"os"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func (s *Server) startSpan(r *http.Request) (context.Context, trace.Span) {
	tracer := s.Tracer
	if tracer == nil {
		tracer = noop.NewTracerProvider().Tracer("")
	}
	return tracer.Start(r.Context(), "POST /v1/stream",
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(
			attribute.String("http.request.method", http.MethodPost),
			attribute.String("http.route", "/v1/stream"),
			attribute.String("gen_ai.operation.name", "chat"),
			attribute.Bool("gen_ai.request.stream", true),
		))
}

// record writes how a request ended to its span and to the log. ctx must be the
// request's own context, so that its error means the client left.
func (s *Server) record(ctx context.Context, res result, total time.Duration) {
	outcome := outcomeOf(res, ctx.Err() != nil)
	span := trace.SpanFromContext(ctx)
	span.SetAttributes(
		attribute.Int("http.response.status_code", res.status),
		attribute.String("gateway.outcome", outcome),
		attribute.Int("gateway.tokens", res.tokens),
	)
	log := s.Log.With("outcome", outcome, "tokens", res.tokens, "status", res.status, "total", total)
	if res.firstToken > 0 {
		span.SetAttributes(attribute.Float64("gen_ai.response.time_to_first_chunk", res.firstToken.Seconds()))
		log = log.With("first_token", res.firstToken)
	}
	if span.SpanContext().IsValid() {
		log = log.With("trace_id", span.SpanContext().TraceID())
	}

	switch outcome {
	case "completed":
		log.Info("stream")
	case "timeout", "failed":
		span.SetAttributes(attribute.String("error.type", errorType(outcome)))
		span.SetStatus(codes.Error, res.err.Error())
		log.Error("stream", "err", res.err)
	default: // the client's doing, so not an error of this service
		log.Info("stream", "err", res.err)
	}
}

func outcomeOf(res result, clientLeft bool) string {
	switch {
	case res.err == nil:
		return "completed"
	case res.status >= 400 && res.status < 500:
		return "rejected"
	case errors.Is(res.err, errTimeout), errors.Is(res.err, os.ErrDeadlineExceeded):
		return "timeout"
	case clientLeft: // which also sets err
		return "cancelled"
	default:
		return "failed"
	}
}

// errorType uses OpenTelemetry's well-known values.
func errorType(outcome string) string {
	if outcome == "timeout" {
		return "timeout"
	}
	return "_OTHER"
}
