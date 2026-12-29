package server

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/manuelrojas19/model-gateway/internal/provider"
)

// streamFunc lets a test supply a provider as a function.
type streamFunc func(context.Context) <-chan provider.Event

func (f streamFunc) Stream(ctx context.Context, _ provider.Request) (<-chan provider.Event, error) {
	return f(ctx), nil
}

func post(t *testing.T, ctx context.Context, p provider.Provider, body string) *http.Response {
	t.Helper()
	s := &Server{Provider: p, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/stream", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { res.Body.Close() })
	return res
}

func TestStreamReplies(t *testing.T) {
	const (
		one    = "event: token\ndata: {\"text\":\"one\"}\n\n"
		two    = "event: token\ndata: {\"text\":\"two\"}\n\n"
		done   = "event: done\ndata: {}\n\n"
		failed = "event: error\ndata: {\"message\":\"the provider failed\"}\n\n"
	)
	tokens := []string{"one", "two"}
	noFinalEvent := streamFunc(func(context.Context) <-chan provider.Event {
		events := make(chan provider.Event, 1)
		events <- provider.Event{Kind: provider.KindToken, Token: "one"}
		close(events)
		return events
	})

	tests := []struct {
		name     string
		provider provider.Provider
		body     string
		status   int
		want     string
	}{
		{"normal", &provider.Fake{Mode: provider.ModeNormal, Tokens: tokens}, `{"prompt":"hi"}`, 200, one + two + done},
		{"slow", &provider.Fake{Mode: provider.ModeSlow, Tokens: tokens, Delay: time.Millisecond}, `{"prompt":"hi"}`, 200, one + two + done},
		{"fails before the first token", &provider.Fake{Mode: provider.ModeFail, Tokens: tokens}, `{"prompt":"hi"}`, 502, "the provider failed\n"},
		{"fails after one token", &provider.Fake{Mode: provider.ModeFail, Tokens: tokens, FailAfter: 1}, `{"prompt":"hi"}`, 200, one + failed},
		{"closes without a final event", noFinalEvent, `{"prompt":"hi"}`, 200, one + failed},
		{"no prompt", &provider.Fake{Mode: provider.ModeNormal}, `{}`, 400, "body must be JSON with a prompt\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := post(t, t.Context(), tt.provider, tt.body)
			got, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			if res.StatusCode != tt.status || string(got) != tt.want {
				t.Fatalf("got %d %q, want %d %q", res.StatusCode, got, tt.status, tt.want)
			}
		})
	}
}

// refusedProvider fails before its stream starts.
type refusedProvider struct{ err error }

func (p refusedProvider) Stream(context.Context, provider.Request) (<-chan provider.Event, error) {
	return nil, p.err
}

// The client gets a status it can act on, and never the provider's own words.
func TestRefusedRequestStatus(t *testing.T) {
	const secret = "ollama: internal detail"
	tests := []struct {
		name   string
		err    error
		status int
		want   string
	}{
		{"unknown model", fmt.Errorf("%w: %s", provider.ErrModelNotFound, secret), 404, "model not found\n"},
		{"overloaded", fmt.Errorf("%w: %s", provider.ErrOverloaded, secret), 503, "the provider is overloaded, try again later\n"},
		{"any other failure", errors.New(secret), 502, "the provider failed\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res := post(t, t.Context(), refusedProvider{tt.err}, `{"prompt":"hi"}`)
			got, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			if res.StatusCode != tt.status || string(got) != tt.want {
				t.Fatalf("got %d %q, want %d %q", res.StatusCode, got, tt.status, tt.want)
			}
		})
	}
}

// The provider hangs after one token. The client must already have that token,
// and leaving must stop the provider.
func TestClientDisconnectStopsProvider(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	stopped := make(chan struct{})
	p := streamFunc(func(ctx context.Context) <-chan provider.Event {
		events := make(chan provider.Event)
		go func() {
			defer close(stopped)
			defer close(events)
			events <- provider.Event{Kind: provider.KindToken, Token: "one"}
			<-ctx.Done()
		}()
		return events
	})

	res := post(t, ctx, p, `{"prompt":"hi"}`)
	line, err := bufio.NewReader(res.Body).ReadString('\n')
	if err != nil || line != "event: token\n" {
		t.Fatalf("got %q, %v; want the first token while the stream is open", line, err)
	}

	cancel()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("provider still running 2s after the client left")
	}
}
