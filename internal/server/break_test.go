package server

import (
	"bufio"
	"context"
	"io"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/manuelrojas19/model-gateway/internal/provider"
)

// The tests in this file measure the whole process, so they must not call
// t.Parallel.

// stacks returns the stack of every goroutine.
func stacks() string {
	buf := make([]byte, 1<<20)
	for {
		if n := runtime.Stack(buf, true); n < len(buf) {
			return string(buf[:n])
		}
		buf = make([]byte, 2*len(buf))
	}
}

func TestDroppedStreamsLeaveNothingBehind(t *testing.T) {
	const streams = 500
	p := &provider.Fake{Mode: provider.ModeHang, Tokens: []string{"one"}}
	ts, spans, _ := startTracedServer(t, p, Limits{FirstToken: time.Minute, Idle: time.Minute, Total: time.Minute})
	before := runtime.NumGoroutine()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	transport := &http.Transport{}
	client := &http.Client{Transport: transport}
	bodies := make([]io.Closer, streams)
	dialing := make(chan struct{}, 50) // stay below the system's accept queue
	var wg sync.WaitGroup
	for i := range streams {
		wg.Go(func() {
			dialing <- struct{}{}
			defer func() { <-dialing }()
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/stream", strings.NewReader(`{"prompt":"hi"}`))
			if err != nil {
				t.Error(err)
				return
			}
			res, err := client.Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			bodies[i] = res.Body
			if _, err := bufio.NewReader(res.Body).ReadString('\n'); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}

	open := stacks()
	count := func(function string) int { return strings.Count(open, "\n"+function+"(") }
	providers := count("github.com/manuelrojas19/model-gateway/internal/provider.(*Fake).hang")
	t.Logf("%d streams open: %d provider goroutines, %d connection handlers, %d background readers",
		streams, providers, count("net/http.(*conn).serve"), count("net/http.(*connReader).backgroundRead"))
	if providers != streams {
		t.Fatalf("got %d provider goroutines, want %d", providers, streams)
	}

	dropped := time.Now()
	cancel()
	for _, body := range bodies {
		body.Close()
	}
	transport.CloseIdleConnections()
	for runtime.NumGoroutine() > before {
		if time.Since(dropped) > 5*time.Second {
			t.Fatalf("%d goroutines before, %d now:\n%.4000s", before, runtime.NumGoroutine(), stacks())
		}
		time.Sleep(time.Millisecond)
	}
	t.Logf("all released %v after the drop", time.Since(dropped).Round(time.Millisecond))

	ended := spans.Ended()
	if len(ended) != streams {
		t.Fatalf("got %d spans, want %d", len(ended), streams)
	}
	for _, span := range ended {
		for _, a := range span.Attributes() {
			if a.Key == "gateway.outcome" && a.Value.AsString() != "cancelled" {
				t.Fatalf("got outcome %q, want cancelled", a.Value.AsString())
			}
		}
	}
}

// The provider produces as fast as it is allowed to, and the client reads
// slowly. The provider must wait instead of filling memory.
func TestSlowClientDoesNotFillMemory(t *testing.T) {
	const (
		size  = 64 << 10
		limit = 32 << 20 // room for the socket buffers of both sides
	)
	token := strings.Repeat("x", size)
	var produced atomic.Int64
	p := streamFunc(func(ctx context.Context) <-chan provider.Event {
		events := make(chan provider.Event)
		go func() {
			defer close(events)
			for {
				select {
				case events <- provider.Event{Kind: provider.KindToken, Token: token}:
					produced.Add(size)
				case <-ctx.Done():
					return
				}
			}
		}()
		return events
	})
	ts, _ := startServer(t, p, Limits{})
	heap := func() int64 {
		var m runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}

	before := heap()
	res := ask(t, ts)
	var read, peak int64
	for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		n, err := io.CopyN(io.Discard, res.Body, size)
		if err != nil {
			t.Fatal(err)
		}
		read += n
		peak = max(peak, heap()-before)
	}
	waiting := produced.Load() - read
	t.Logf("client read %d KB, provider was %d KB ahead, heap grew %d KB at most", read>>10, waiting>>10, peak>>10)
	if waiting > limit || peak > limit {
		t.Fatalf("provider %d bytes ahead and heap grew %d bytes, want at most %d", waiting, peak, limit)
	}
}
