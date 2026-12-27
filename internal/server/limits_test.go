package server

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/manuelrojas19/model-gateway/internal/provider"
)

// logBuffer is a log destination that a test can read while it is written.
type logBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuffer) waitFor(t *testing.T, want string) {
	t.Helper()
	var got string
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		b.mu.Lock()
		got = b.buf.String()
		b.mu.Unlock()
		if strings.Contains(got, want) {
			return
		}
	}
	t.Fatalf("log has no %q:\n%s", want, got)
}

// blockedProvider never accepts the request.
type blockedProvider struct{}

func (blockedProvider) Stream(ctx context.Context, _ provider.Request) (<-chan provider.Event, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func startServer(t *testing.T, p provider.Provider, l Limits) (*httptest.Server, *logBuffer) {
	t.Helper()
	log := &logBuffer{}
	s := &Server{Provider: p, Limits: l, Log: slog.New(slog.NewTextHandler(log, nil))}
	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)
	return ts, log
}

func ask(t *testing.T, ts *httptest.Server) *http.Response {
	t.Helper()
	res, err := ts.Client().Post(ts.URL+"/v1/stream", "application/json", strings.NewReader(`{"prompt":"hi"}`))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { res.Body.Close() })
	return res
}

func TestLimits(t *testing.T) {
	const (
		one     = "event: token\ndata: {\"text\":\"one\"}\n\n"
		tooLong = "event: error\ndata: {\"message\":\"the provider took too long\"}\n\n"
		short   = 50 * time.Millisecond
	)
	hang := &provider.Fake{Mode: provider.ModeHang, Tokens: []string{"one"}}
	silent := &provider.Fake{Mode: provider.ModeHang}

	tests := []struct {
		name     string
		provider provider.Provider
		limits   Limits
		status   int
		want     string
		log      string
	}{
		{"silent before the first token", silent, Limits{FirstToken: short}, 504, "the provider took too long\n", "first token"},
		{"never accepts the request", blockedProvider{}, Limits{FirstToken: short}, 504, "the provider took too long\n", "first token"},
		{"total runs out before the first token", silent, Limits{Total: short}, 504, "the provider took too long\n", "time limit reached: total"},
		{"silent after one token", hang, Limits{FirstToken: time.Minute, Idle: short}, 200, one + tooLong, "idle between tokens"},
		{"total runs out after one token", hang, Limits{Idle: time.Minute, Total: 4 * short}, 200, one + tooLong, "time limit reached: total"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ts, log := startServer(t, tt.provider, tt.limits)
			res := ask(t, ts)
			got, err := io.ReadAll(res.Body)
			if err != nil {
				t.Fatal(err)
			}
			if res.StatusCode != tt.status || string(got) != tt.want {
				t.Fatalf("got %d %q, want %d %q", res.StatusCode, got, tt.status, tt.want)
			}
			log.waitFor(t, "outcome=timeout")
			log.waitFor(t, tt.log)
		})
	}
}

// The idle and first-token limits must restart or stop, not add up: this reply
// takes longer than either of them.
func TestSteadyStreamOutlivesIdleLimit(t *testing.T) {
	t.Parallel()
	p := &provider.Fake{Mode: provider.ModeSlow, Tokens: make([]string, 20), Delay: 20 * time.Millisecond}
	ts, log := startServer(t, p, Limits{FirstToken: 250 * time.Millisecond, Idle: 250 * time.Millisecond, Total: time.Minute})
	if _, err := io.ReadAll(ask(t, ts).Body); err != nil {
		t.Fatal(err)
	}
	log.waitFor(t, "outcome=completed tokens=20")
}

// A client that stops reading blocks the write, which cancelling the context
// can't interrupt.
func TestClientThatStopsReadingIsDropped(t *testing.T) {
	t.Parallel()
	big := strings.Repeat("x", 64<<10)
	p := streamFunc(func(ctx context.Context) <-chan provider.Event {
		events := make(chan provider.Event)
		go func() {
			defer close(events)
			for {
				select {
				case events <- provider.Event{Kind: provider.KindToken, Token: big}:
				case <-ctx.Done():
					return
				}
			}
		}()
		return events
	})
	ts, log := startServer(t, p, Limits{Total: 300 * time.Millisecond})
	ask(t, ts) // never reads the body
	log.waitFor(t, "outcome=timeout")
}

// The write deadline of one request must not break the next one on the same
// connection.
func TestConnectionIsReusableAfterDeadline(t *testing.T) {
	t.Parallel()
	p := &provider.Fake{Mode: provider.ModeNormal, Tokens: []string{"one"}}
	const total = 50 * time.Millisecond
	ts, _ := startServer(t, p, Limits{Total: total})
	if _, err := io.ReadAll(ask(t, ts).Body); err != nil {
		t.Fatal(err)
	}
	time.Sleep(total + writeGrace + 100*time.Millisecond)

	// An invalid body is answered before a new deadline is set.
	res, err := ts.Client().Post(ts.URL+"/v1/stream", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusBadRequest {
		t.Fatalf("got %d, want 400", res.StatusCode)
	}
}

func TestSlowBodyIsRefused(t *testing.T) {
	t.Parallel()
	p := &provider.Fake{Mode: provider.ModeNormal}
	ts, _ := startServer(t, p, Limits{Body: 100 * time.Millisecond})
	conn, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))

	// Promise 100 bytes, send 10 and go silent.
	if _, err := io.WriteString(conn, "POST /v1/stream HTTP/1.1\r\nHost: test\r\nContent-Length: 100\r\n\r\n{\"prompt\":"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	res, err := http.ReadResponse(reader, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusRequestTimeout {
		t.Fatalf("got %d, want 408", res.StatusCode)
	}
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadByte(); err != io.EOF {
		t.Fatalf("got %v, want the server to close the connection", err)
	}
}

// The body limit must not reach the reply, which here takes longer.
func TestStreamOutlivesBodyLimit(t *testing.T) {
	t.Parallel()
	p := &provider.Fake{Mode: provider.ModeSlow, Tokens: make([]string, 10), Delay: 50 * time.Millisecond}
	ts, log := startServer(t, p, Limits{Body: 200 * time.Millisecond})
	if _, err := io.ReadAll(ask(t, ts).Body); err != nil {
		t.Fatal(err)
	}
	log.waitFor(t, "outcome=completed tokens=10")
}
