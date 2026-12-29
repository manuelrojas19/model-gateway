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
	"os"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/manuelrojas19/model-gateway/internal/provider"
)

const maxBodyBytes = 1 << 20

// writeGrace is the extra time after the total deadline to send the client the
// final error event.
const writeGrace = time.Second

// errNoFinalEvent means the provider closed its channel without saying whether
// the reply was complete. The gateway treats that as a failure.
var errNoFinalEvent = errors.New("provider stopped without a final event")

// Each limit has its own error, so the log says which one ran out. All of them
// match errTimeout.
var (
	errTimeout    = errors.New("time limit reached")
	errFirstToken = fmt.Errorf("%w: first token", errTimeout)
	errIdle       = fmt.Errorf("%w: idle between tokens", errTimeout)
	errTotal      = fmt.Errorf("%w: total", errTimeout)
)

// Limits bounds how long a request may take. Zero means no limit.
type Limits struct {
	Body       time.Duration // the client sending its request body
	FirstToken time.Duration // from calling the provider to its first event
	Idle       time.Duration // provider silence between two events
	Total      time.Duration // the whole reply
}

// Server streams replies from one provider.
type Server struct {
	Provider provider.Provider
	Limits   Limits
	Log      *slog.Logger
	Tracer   trace.Tracer // optional
}

// Handler returns the gateway's routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/stream", s.stream)
	return mux
}

// result is how a request ended.
type result struct {
	status     int           // the HTTP status sent to the client
	tokens     int           // token events sent to the client
	firstToken time.Duration // from calling the provider; zero if none arrived
	err        error
}

func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx, span := s.startSpan(r)
	defer span.End()

	res := s.handle(ctx, w, r)
	s.record(ctx, res, time.Since(start))
}

// handle answers one request.
func (s *Server) handle(ctx context.Context, w http.ResponseWriter, r *http.Request) result {
	// Read the whole body first: net/http only notices a client disconnect,
	// and cancels r.Context(), once the body has been read to the end.
	body, err := s.readBody(w, r)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		return reject(w, http.StatusRequestTimeout, "the request body took too long")
	}
	if err != nil {
		return reject(w, http.StatusBadRequest, "cannot read the request body")
	}
	var in struct {
		Model  string `json:"model"`
		Prompt string `json:"prompt"`
	}
	if err := json.Unmarshal(body, &in); err != nil || in.Prompt == "" {
		return reject(w, http.StatusBadRequest, "body must be JSON with a prompt")
	}

	if in.Model != "" {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("gen_ai.request.model", in.Model))
	}

	if s.Limits.Total > 0 {
		deadline := time.Now().Add(s.Limits.Total)
		var stop context.CancelFunc
		ctx, stop = context.WithDeadlineCause(ctx, deadline, errTotal)
		defer stop()

		// Cancelling ctx can't interrupt a write to a client that stopped
		// reading, so the connection needs its own deadline. It is cleared
		// afterwards because the client may reuse the connection.
		rc := http.NewResponseController(w)
		if err := rc.SetWriteDeadline(deadline.Add(writeGrace)); err != nil {
			s.Log.Warn("cannot limit writes", "err", err)
		}
		defer rc.SetWriteDeadline(time.Time{})
	}

	return s.relay(ctx, w, provider.Request{Model: in.Model, Prompt: in.Prompt})
}

// reject answers a request that is the client's fault.
func reject(w http.ResponseWriter, status int, message string) result {
	http.Error(w, message, status)
	return result{status: status, err: errors.New(message)}
}

// readBody reads the whole request body within Limits.Body.
func (s *Server) readBody(w http.ResponseWriter, r *http.Request) ([]byte, error) {
	rc := http.NewResponseController(w)
	if s.Limits.Body > 0 {
		if err := rc.SetReadDeadline(time.Now().Add(s.Limits.Body)); err != nil {
			return nil, err
		}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		// Keep the deadline: net/http may try to read the rest of the body.
		w.Header().Set("Connection", "close")
		return nil, err
	}
	// Clear it: net/http keeps reading in the background to notice a client
	// disconnect, and an expired deadline there would cancel the stream.
	if s.Limits.Body > 0 {
		err = rc.SetReadDeadline(time.Time{})
	}
	return body, err
}

// relay copies the provider's events to w.
func (s *Server) relay(ctx context.Context, w http.ResponseWriter, req provider.Request) result {
	// Cancelled when the client leaves, when a limit runs out and when this
	// function returns, so the provider always stops. A limit gives its own reason.
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	start := time.Now()
	stop := startLimit(cancel, s.Limits.FirstToken, errFirstToken)
	defer stop()
	events, err := s.Provider.Stream(ctx, req)
	if err != nil {
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		return failBeforeCommit(w, err)
	}

	// Wait for the first event before writing anything. Until then a failure
	// can still be a real HTTP error.
	event := next(ctx, events)
	stop()
	if event.Kind == provider.KindError {
		return failBeforeCommit(w, event.Err)
	}

	// Commit point: from here the status is 200, and a failure can only be
	// reported inside the stream.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")

	res := result{status: http.StatusOK}
	if event.Kind == provider.KindToken {
		res.firstToken = time.Since(start)
	}

	for {
		switch event.Kind {
		case provider.KindToken:
			if err := writeEvent(w, "token", map[string]string{"text": event.Token}); err != nil {
				res.err = err
				return res
			}
			res.tokens++
		case provider.KindDone:
			res.err = writeEvent(w, "done", struct{}{})
			return res
		default:
			// The client gets a fixed message; the details stay in the log.
			_, message := publicError(event.Err)
			res.err = errors.Join(event.Err, writeEvent(w, "error", map[string]string{"message": message}))
			return res
		}

		stop := startLimit(cancel, s.Limits.Idle, errIdle)
		event = next(ctx, events)
		stop()
	}
}

// startLimit cancels the request with cause after d, unless stop is called
// first.
func startLimit(cancel context.CancelCauseFunc, d time.Duration, cause error) (stop func()) {
	if d <= 0 {
		return func() {}
	}
	timer := time.AfterFunc(d, func() { cancel(cause) })
	return func() { timer.Stop() }
}

// failBeforeCommit answers with a real HTTP error.
func failBeforeCommit(w http.ResponseWriter, err error) result {
	status, message := publicError(err)
	http.Error(w, message, status)
	return result{status: status, err: err}
}

// publicError is what the client may know about err. After the commit point
// only the message can still be sent.
func publicError(err error) (status int, message string) {
	switch {
	case errors.Is(err, errTimeout):
		return http.StatusGatewayTimeout, "the provider took too long"
	case errors.Is(err, provider.ErrModelNotFound):
		return http.StatusNotFound, "model not found"
	case errors.Is(err, provider.ErrOverloaded):
		return http.StatusServiceUnavailable, "the provider is overloaded, try again later"
	default:
		return http.StatusBadGateway, "the provider failed"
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
		return fail(context.Cause(ctx))
	case event, ok := <-events:
		// A cancelled provider closes its channel or reports an error. The
		// real reason is then why ctx was cancelled.
		if ctx.Err() != nil && (!ok || event.Kind == provider.KindError) {
			return fail(context.Cause(ctx))
		}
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
