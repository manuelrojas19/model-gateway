// Package server exposes a model provider over HTTP as server-sent events.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"

	"github.com/manuelrojas19/model-gateway/internal/provider"
)

const maxBodyBytes = 1 << 20

// errNoFinalEvent means the provider closed its channel without saying whether
// the reply was complete. The gateway treats that as a failure.
var errNoFinalEvent = errors.New("provider stopped without a final event")

// Server streams replies from one provider.
type Server struct {
	Provider provider.Provider
	Log      *slog.Logger
}

// Handler returns the gateway's routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/stream", s.stream)
	return mux
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	// Read the whole body first: net/http only notices a client disconnect,
	// and cancels r.Context(), once the body has been read to the end.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		http.Error(w, "cannot read the request body", http.StatusBadRequest)
		return
	}
	var in struct {
		Model  string `json:"model"`
		Prompt string `json:"prompt"`
	}
	if err := json.Unmarshal(body, &in); err != nil || in.Prompt == "" {
		http.Error(w, "body must be JSON with a prompt", http.StatusBadRequest)
		return
	}

	// Cancelled when the client leaves, and also when this handler returns, so
	// the provider always stops.
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	tokens, err := s.relay(ctx, w, provider.Request{Model: in.Model, Prompt: in.Prompt})
	switch {
	case err == nil:
		s.Log.Info("stream", "outcome", "completed", "tokens", tokens)
	case r.Context().Err() != nil: // the client left, which also sets err
		s.Log.Info("stream", "outcome", "cancelled", "tokens", tokens)
	default:
		s.Log.Error("stream", "outcome", "failed", "tokens", tokens, "err", err)
	}
}

// relay copies the provider's events to w and returns how many tokens it sent.
func (s *Server) relay(ctx context.Context, w http.ResponseWriter, req provider.Request) (int, error) {
	events, err := s.Provider.Stream(ctx, req)
	if err != nil {
		http.Error(w, "the provider failed", http.StatusBadGateway)
		return 0, err
	}

	// Wait for the first event before writing anything. Until then a failure
	// can still be a real HTTP error.
	event := next(ctx, events)
	if event.Kind == provider.KindError {
		http.Error(w, "the provider failed", http.StatusBadGateway)
		return 0, event.Err
	}

	// Commit point: from here the status is 200, and a failure can only be
	// reported inside the stream.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")

	for tokens := 0; ; event = next(ctx, events) {
		switch event.Kind {
		case provider.KindToken:
			if err := writeEvent(w, "token", map[string]string{"text": event.Token}); err != nil {
				return tokens, err
			}
			tokens++
		case provider.KindDone:
			return tokens, writeEvent(w, "done", struct{}{})
		default:
			// The client gets a fixed message; the details stay in the log.
			msg := map[string]string{"message": "the provider failed"}
			return tokens, errors.Join(event.Err, writeEvent(w, "error", msg))
		}
	}
}

// next returns the provider's next event. Cancellation, a channel closed too
// early and an invalid kind all become a KindError event.
func next(ctx context.Context, events <-chan provider.Event) provider.Event {
	fail := func(err error) provider.Event {
		return provider.Event{Kind: provider.KindError, Err: err}
	}
	select {
	case <-ctx.Done():
		return fail(ctx.Err())
	case event, ok := <-events:
		if !ok {
			return fail(errNoFinalEvent)
		}
		switch event.Kind {
		case provider.KindToken, provider.KindDone, provider.KindError:
			return event
		default:
			return fail(fmt.Errorf("invalid event kind %d", event.Kind))
		}
	}
}

// writeEvent sends one server-sent event and flushes it, so it leaves now
// instead of waiting in a buffer. JSON keeps newlines out of the data line.
func writeEvent(w http.ResponseWriter, name string, data any) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, payload); err != nil {
		return err
	}
	return http.NewResponseController(w).Flush()
}
