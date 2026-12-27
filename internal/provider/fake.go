package provider

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Mode selects how a Fake behaves.
type Mode string

const (
	ModeNormal Mode = "normal" // sends every token, then KindDone
	ModeHang   Mode = "hang"   // sends the first token, then nothing more
	ModeFail   Mode = "fail"   // sends FailAfter tokens, then KindError
	ModeSlow   Mode = "slow"   // like normal, but waits Delay before each token
)

// ErrFake is the failure that ModeFail reports.
var ErrFake = errors.New("fake provider: simulated failure")

// Fake is a Provider with predictable behavior, for tests and local runs.
type Fake struct {
	Mode      Mode
	Tokens    []string
	FailAfter int           // used by ModeFail
	Delay     time.Duration // used by ModeSlow
}

var _ Provider = (*Fake)(nil)

// Stream implements Provider.
func (f *Fake) Stream(ctx context.Context, _ Request) (<-chan Event, error) {
	var run func(context.Context, chan<- Event)
	switch f.Mode {
	case ModeNormal:
		run = f.normal
	case ModeHang:
		run = f.hang
	case ModeFail:
		run = f.fail
	case ModeSlow:
		run = f.slow
	default:
		return nil, fmt.Errorf("fake provider: unknown mode %q", f.Mode)
	}

	events := make(chan Event)
	go func() {
		defer close(events)
		run(ctx, events)
	}()
	return events, nil
}

func (f *Fake) normal(ctx context.Context, events chan<- Event) {
	for _, token := range f.Tokens {
		if !send(ctx, events, Event{Kind: KindToken, Token: token}) {
			return
		}
	}
	send(ctx, events, Event{Kind: KindDone})
}

func (f *Fake) hang(ctx context.Context, events chan<- Event) {
	if len(f.Tokens) > 0 && !send(ctx, events, Event{Kind: KindToken, Token: f.Tokens[0]}) {
		return
	}
	<-ctx.Done()
}

func (f *Fake) fail(ctx context.Context, events chan<- Event) {
	for _, token := range f.Tokens[:min(f.FailAfter, len(f.Tokens))] {
		if !send(ctx, events, Event{Kind: KindToken, Token: token}) {
			return
		}
	}
	send(ctx, events, Event{Kind: KindError, Err: ErrFake})
}

func (f *Fake) slow(ctx context.Context, events chan<- Event) {
	for _, token := range f.Tokens {
		select {
		case <-time.After(f.Delay):
		case <-ctx.Done():
			return
		}
		if !send(ctx, events, Event{Kind: KindToken, Token: token}) {
			return
		}
	}
	send(ctx, events, Event{Kind: KindDone})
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
