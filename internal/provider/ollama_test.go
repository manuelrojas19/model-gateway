package provider

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// newOllama returns a provider connected to a local server that runs handler.
func newOllama(t *testing.T, handler http.HandlerFunc) *Ollama {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return &Ollama{BaseURL: srv.URL, Client: srv.Client()}
}

// collect reads every event until the channel closes.
func collect(t *testing.T, events <-chan Event) (tokens []string, last Event) {
	t.Helper()
	timeout := time.After(2 * time.Second)
	for {
		select {
		case e, ok := <-events:
			if !ok {
				return tokens, last
			}
			if e.Kind == KindToken {
				tokens = append(tokens, e.Token)
			}
			last = e
		case <-timeout:
			t.Fatal("stream still open after 2s")
		}
	}
}

func TestOllamaSendsTheRequest(t *testing.T) {
	var path string
	var got map[string]any
	o := newOllama(t, func(w http.ResponseWriter, r *http.Request) {
		path = r.Method + " " + r.URL.Path
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Error(err)
		}
		io.WriteString(w, `{"done":true}`+"\n")
	})
	events, err := o.Stream(t.Context(), Request{Model: "m", Prompt: "Hi"})
	if err != nil {
		t.Fatal(err)
	}
	collect(t, events)

	if path != "POST /api/chat" {
		t.Errorf("got %q, want POST /api/chat", path)
	}
	if got["model"] != "m" || got["stream"] != true || got["think"] != false {
		t.Errorf("unexpected request: %v", got)
	}
	messages, _ := got["messages"].([]any)
	if len(messages) != 1 {
		t.Fatalf("got %d messages, want 1", len(messages))
	}
	if m, _ := messages[0].(map[string]any); m["role"] != "user" || m["content"] != "Hi" {
		t.Errorf("unexpected message: %v", m)
	}
}

func TestOllamaLoadsTheDefaultModel(t *testing.T) {
	var got map[string]any
	o := newOllama(t, func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Error(err)
		}
		io.WriteString(w, `{"done":true,"done_reason":"load"}`)
	})
	o.Model, o.KeepAlive = "default", 30*time.Minute
	if err := o.Load(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, ok := got["messages"]; ok || got["model"] != "default" || got["keep_alive"] != "30m0s" {
		t.Errorf("unexpected request: %v", got)
	}
}

func TestOllamaChoosesTheModel(t *testing.T) {
	for asked, want := range map[string]string{"": "default", "other": "other"} {
		var got struct{ Model string }
		o := newOllama(t, func(w http.ResponseWriter, r *http.Request) {
			if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
				t.Error(err)
			}
			io.WriteString(w, `{"done":true}`+"\n")
		})
		o.Model = "default"
		events, err := o.Stream(t.Context(), Request{Model: asked, Prompt: "Hi"})
		if err != nil {
			t.Fatal(err)
		}
		collect(t, events)
		if got.Model != want {
			t.Errorf("asked for %q: got model %q, want %q", asked, got.Model, want)
		}
	}
}

// Every way a reply can end. Only done:true counts as complete.
func TestOllamaEndings(t *testing.T) {
	const twoTokens = `{"message":{"content":"Paris"},"done":false}` + "\n" +
		`{"message":{"content":" is"},"done":false}` + "\n"

	tests := []struct {
		name    string
		reply   string
		abort   bool // break the connection instead of ending the body
		want    EventKind
		wantErr string
	}{
		{name: "done", reply: twoTokens + `{"message":{"content":""},"done":true}` + "\n", want: KindDone},
		{name: "error line", reply: twoTokens + `{"error":"model crashed"}` + "\n", want: KindError, wantErr: "model crashed"},
		{name: "broken connection", reply: twoTokens, abort: true, want: KindError, wantErr: "read reply"},
		{name: "clean end without done", reply: twoTokens, want: KindError, wantErr: errIncomplete.Error()},
		{name: "invalid JSON", reply: twoTokens + "oops\n", want: KindError, wantErr: "decode line"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := newOllama(t, func(w http.ResponseWriter, _ *http.Request) {
				io.WriteString(w, tt.reply)
				if tt.abort {
					w.(http.Flusher).Flush()
					panic(http.ErrAbortHandler)
				}
			})
			events, err := o.Stream(t.Context(), Request{Model: "m", Prompt: "Hi"})
			if err != nil {
				t.Fatal(err)
			}
			tokens, last := collect(t, events)
			if want := []string{"Paris", " is"}; !slices.Equal(tokens, want) {
				t.Errorf("got tokens %q, want %q", tokens, want)
			}
			if last.Kind != tt.want {
				t.Fatalf("got last event %+v, want kind %d", last, tt.want)
			}
			if tt.wantErr != "" && !strings.Contains(last.Err.Error(), tt.wantErr) {
				t.Errorf("got error %q, want it to contain %q", last.Err, tt.wantErr)
			}
		})
	}
}

// A single line may be longer than the scanner's default limit of 64 KiB.
func TestOllamaAcceptsALongLine(t *testing.T) {
	long := strings.Repeat("a", 100_000)
	o := newOllama(t, func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, `{"message":{"content":"`+long+`"},"done":true}`+"\n")
	})
	events, err := o.Stream(t.Context(), Request{Model: "m", Prompt: "Hi"})
	if err != nil {
		t.Fatal(err)
	}
	tokens, last := collect(t, events)
	if last.Kind != KindDone || len(tokens) != 1 || tokens[0] != long {
		t.Fatalf("got %d tokens and last kind %d (%v)", len(tokens), last.Kind, last.Err)
	}
}

func TestOllamaReportsABadStatusBeforeTheStream(t *testing.T) {
	tests := []struct {
		name   string
		status int
		body   string
		want   error // nil means neither known error
	}{
		{"unknown model", 404, `{"error":"model 'm' not found"}`, ErrModelNotFound},
		{"wrong address", 404, "404 page not found", nil},
		{"queue full", 503, `{"error":"server busy"}`, ErrOverloaded},
		{"internal failure", 500, `{"error":"out of memory"}`, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			o := newOllama(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			})
			_, err := o.Stream(t.Context(), Request{Model: "m", Prompt: "Hi"})
			if err == nil || !strings.Contains(err.Error(), strconv.Itoa(tt.status)) {
				t.Fatalf("got %v, want an error with status %d", err, tt.status)
			}
			for _, known := range []error{ErrModelNotFound, ErrOverloaded} {
				if got, want := errors.Is(err, known), known == tt.want; got != want {
					t.Errorf("errors.Is(%q, %q) = %v, want %v", err, known, got, want)
				}
			}
		})
	}
}

// Cancelling must release both ends: our goroutine and the call to Ollama.
func TestOllamaStopsWhenCancelled(t *testing.T) {
	released := make(chan struct{})
	o := newOllama(t, func(w http.ResponseWriter, r *http.Request) {
		// Read the body, or net/http does not notice the disconnect.
		io.Copy(io.Discard, r.Body)
		io.WriteString(w, `{"message":{"content":"Paris"},"done":false}`+"\n")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			close(released)
		case <-time.After(3 * time.Second):
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	events, err := o.Stream(ctx, Request{Model: "m", Prompt: "Hi"})
	if err != nil {
		t.Fatal(err)
	}
	if e := <-events; e.Token != "Paris" {
		t.Fatalf("got %+v, want the first token", e)
	}

	// The provider is now waiting for a line that will not come.
	cancel()
	if _, last := collect(t, events); last.Kind == KindDone {
		t.Fatal("a cancelled reply ended as done")
	} else if last.Kind == KindError && !errors.Is(last.Err, context.Canceled) {
		t.Fatalf("got %v, want context.Canceled", last.Err)
	}
	select {
	case <-released:
	case <-time.After(2 * time.Second):
		t.Fatal("the call to Ollama is still open 2s after cancellation")
	}
}
