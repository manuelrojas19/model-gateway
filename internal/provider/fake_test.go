package provider

import (
	"context"
	"slices"
	"testing"
	"time"
)

func TestFakeNormalSendsTokensThenDone(t *testing.T) {
	f := &Fake{Mode: ModeNormal, Tokens: []string{"Hello", " world"}}
	events, err := f.Stream(t.Context(), Request{})
	if err != nil {
		t.Fatal(err)
	}

	var got []Event
	for e := range events {
		got = append(got, e)
	}
	want := []Event{
		{Kind: KindToken, Token: "Hello"},
		{Kind: KindToken, Token: " world"},
		{Kind: KindDone},
	}
	if !slices.Equal(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestFakeNormalStopsWhenCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// Far more tokens than can be read before the cancellation is noticed.
	f := &Fake{Mode: ModeNormal, Tokens: make([]string, 100_000)}
	events, err := f.Stream(ctx, Request{})
	if err != nil {
		t.Fatal(err)
	}
	<-events
	cancel()

	timeout := time.After(time.Second)
	for {
		select {
		case e, ok := <-events:
			if !ok {
				return
			}
			if e.Kind == KindDone {
				t.Fatal("stream finished normally after cancellation")
			}
		case <-timeout:
			t.Fatal("channel still open 1s after cancellation")
		}
	}
}

func TestFakeRejectsUnknownMode(t *testing.T) {
	if _, err := (&Fake{Mode: "nope"}).Stream(t.Context(), Request{}); err == nil {
		t.Fatal("want an error for an unknown mode")
	}
}

func TestFakeHangStaysOpenUntilCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f := &Fake{Mode: ModeHang, Tokens: []string{"one", "two"}}
	events, err := f.Stream(ctx, Request{})
	if err != nil {
		t.Fatal(err)
	}
	if e := <-events; e.Token != "one" {
		t.Fatalf("got %+v, want the first token", e)
	}

	select {
	case e, ok := <-events:
		t.Fatalf("want silence, got %+v (open: %v)", e, ok)
	case <-time.After(50 * time.Millisecond):
	}

	cancel()
	select {
	case e, ok := <-events:
		if ok {
			t.Fatalf("got %+v after cancellation, want a closed channel", e)
		}
	case <-time.After(time.Second):
		t.Fatal("channel still open 1s after cancellation")
	}
}

func TestFakeFailSendsTokensThenError(t *testing.T) {
	f := &Fake{Mode: ModeFail, Tokens: []string{"one", "two"}, FailAfter: 1}
	events, err := f.Stream(t.Context(), Request{})
	if err != nil {
		t.Fatal(err)
	}
	var got []Event
	for e := range events {
		got = append(got, e)
	}
	want := []Event{{Kind: KindToken, Token: "one"}, {Kind: KindError, Err: ErrFake}}
	if !slices.Equal(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
