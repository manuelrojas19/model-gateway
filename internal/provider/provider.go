// Package provider defines the contract between the gateway and a model provider.
package provider

import (
	"context"
	"errors"
)

// Failures that a client can act on. A provider wraps one of them when it knows
// the reason; the server then chooses what to tell the client.
var (
	ErrModelNotFound = errors.New("model not found")
	ErrOverloaded    = errors.New("provider overloaded")
)

// Request is what a client asks a model to do.
type Request struct {
	Model  string
	Prompt string
}

// EventKind says what an Event means.
type EventKind int

// Kinds start at 1, so an Event with no Kind set is invalid instead of looking
// like a token.
const (
	KindToken EventKind = iota + 1 // a piece of the reply; Token is set
	KindDone                       // the reply finished normally
	KindError                      // the provider failed; Err is set
)

// Event is one item in a streamed reply. KindDone and KindError are final: no
// event follows them.
type Event struct {
	Kind  EventKind
	Token string
	Err   error
}

// Provider streams a model's reply.
//
// Stream may block until the provider accepts the request. The returned error
// covers failures before the stream starts. Later failures
// arrive as an Event. The provider closes the channel when it stops, and it
// must stop when ctx is cancelled.
type Provider interface {
	Stream(ctx context.Context, req Request) (<-chan Event, error)
}

// send delivers e, or reports false if ctx is cancelled first.
func send(ctx context.Context, events chan<- Event, e Event) bool {
	select {
	case events <- e:
		return true
	case <-ctx.Done():
		return false
	}
}
