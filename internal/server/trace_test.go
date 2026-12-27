package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/manuelrojas19/model-gateway/internal/provider"
)

func startTracedServer(t *testing.T, p provider.Provider, l Limits) (*httptest.Server, *tracetest.SpanRecorder, *logBuffer) {
	t.Helper()
	spans := tracetest.NewSpanRecorder()
	log := &logBuffer{}
	s := &Server{
		Provider: p,
		Limits:   l,
		Log:      slog.New(slog.NewTextHandler(log, nil)),
		Tracer:   sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)).Tracer("test"),
	}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return ts, spans, log
}

// onlySpan waits for the request's span, which ends just after the response.
func onlySpan(t *testing.T, spans *tracetest.SpanRecorder) (sdktrace.ReadOnlySpan, map[string]attribute.Value) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); len(spans.Ended()) == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the span never ended")
		}
	}
	if n := len(spans.Ended()); n != 1 {
		t.Fatalf("got %d spans, want 1", n)
	}
	span := spans.Ended()[0]
	attrs := map[string]attribute.Value{}
	for _, a := range span.Attributes() {
		attrs[string(a.Key)] = a.Value
	}
	return span, attrs
}

func TestSpanShowsHowTheRequestEnded(t *testing.T) {
	const body = `{"model":"test-model","prompt":"my secret prompt"}`
	const short = 50 * time.Millisecond
	tokens := []string{"one", "two"}

	tests := []struct {
		name       string
		provider   provider.Provider
		limits     Limits
		body       string
		outcome    string
		status     int64
		tokens     int64
		firstToken bool
		code       codes.Code
	}{
		{"completed", &provider.Fake{Mode: provider.ModeNormal, Tokens: tokens}, Limits{}, body, "completed", 200, 2, true, codes.Unset},
		{"completed without tokens", &provider.Fake{Mode: provider.ModeNormal}, Limits{}, body, "completed", 200, 0, false, codes.Unset},
		{"rejected", &provider.Fake{Mode: provider.ModeNormal}, Limits{}, `{}`, "rejected", 400, 0, false, codes.Unset},
		{"fails before the first token", &provider.Fake{Mode: provider.ModeFail, Tokens: tokens}, Limits{}, body, "failed", 502, 0, false, codes.Error},
		{"fails after one token", &provider.Fake{Mode: provider.ModeFail, Tokens: tokens, FailAfter: 1}, Limits{}, body, "failed", 200, 1, true, codes.Error},
		{"no first token", &provider.Fake{Mode: provider.ModeHang}, Limits{FirstToken: short}, body, "timeout", 504, 0, false, codes.Error},
		{"hangs after one token", &provider.Fake{Mode: provider.ModeHang, Tokens: tokens}, Limits{Idle: short}, body, "timeout", 200, 1, true, codes.Error},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ts, spans, log := startTracedServer(t, tt.provider, tt.limits)
			res, err := ts.Client().Post(ts.URL+"/v1/stream", "application/json", strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			if _, err := io.ReadAll(res.Body); err != nil {
				t.Fatal(err)
			}

			span, attrs := onlySpan(t, spans)
			if got := attrs["gateway.outcome"].AsString(); got != tt.outcome {
				t.Errorf("outcome %q, want %q", got, tt.outcome)
			}
			if got := attrs["http.response.status_code"].AsInt64(); got != tt.status {
				t.Errorf("status %d, want %d", got, tt.status)
			}
			if got := attrs["gateway.tokens"].AsInt64(); got != tt.tokens {
				t.Errorf("tokens %d, want %d", got, tt.tokens)
			}
			if _, got := attrs["gen_ai.response.time_to_first_chunk"]; got != tt.firstToken {
				t.Errorf("has a time to first token: %v, want %v", got, tt.firstToken)
			}
			if got := span.Status().Code; got != tt.code {
				t.Errorf("span status %v, want %v", got, tt.code)
			}
			if strings.Contains(fmt.Sprint(attrs, span.Status(), span.Events()), "secret") {
				t.Error("the span contains the prompt")
			}
			log.waitFor(t, "trace_id="+span.SpanContext().TraceID().String())
		})
	}
}

func TestSpanTimes(t *testing.T) {
	t.Parallel()
	const delay = 50 * time.Millisecond
	p := &provider.Fake{Mode: provider.ModeSlow, Tokens: []string{"one", "two", "three"}, Delay: delay}
	ts, spans, _ := startTracedServer(t, p, Limits{})
	if _, err := io.ReadAll(ask(t, ts).Body); err != nil {
		t.Fatal(err)
	}
	span, attrs := onlySpan(t, spans)
	first := time.Duration(attrs["gen_ai.response.time_to_first_chunk"].AsFloat64() * float64(time.Second))
	total := span.EndTime().Sub(span.StartTime())
	if first < delay || total < 3*delay || first > total-delay {
		t.Fatalf("first token %v and total %v, want at least %v and %v", first, total, delay, 3*delay)
	}
}

func TestSpanOfClientThatLeft(t *testing.T) {
	t.Parallel()
	p := &provider.Fake{Mode: provider.ModeHang, Tokens: []string{"one"}}
	ts, spans, _ := startTracedServer(t, p, Limits{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/stream", strings.NewReader(`{"prompt":"hi"}`))
	if err != nil {
		t.Fatal(err)
	}
	res, err := ts.Client().Do(req) // returns once the first token is sent
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	cancel()

	span, attrs := onlySpan(t, spans)
	if got := attrs["gateway.outcome"].AsString(); got != "cancelled" || span.Status().Code != codes.Unset {
		t.Fatalf("got %q with span status %v, want cancelled and unset", got, span.Status().Code)
	}
}
