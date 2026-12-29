package provider

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
)

const (
	maxLineBytes  = 1 << 20 // the longest line accepted in a reply
	maxErrorBytes = 4 << 10 // how much of an error body is read
)

// errIncomplete means Ollama ended the reply without saying that it finished.
var errIncomplete = errors.New("ollama: stream ended without done")

// Ollama is a Provider that calls Ollama's native chat API.
type Ollama struct {
	BaseURL string // such as http://localhost:11434

	// Client is optional. Its Timeout must stay zero: it includes reading the
	// body, so it would cut long replies. The context carries the limits.
	Client *http.Client
}

var _ Provider = (*Ollama)(nil)

type ollamaMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type ollamaRequest struct {
	Model    string          `json:"model"`
	Messages []ollamaMessage `json:"messages"`
	Stream   bool            `json:"stream"`
	Think    bool            `json:"think"`
}

// ollamaLine is one line of a reply. A failure after the 200 arrives in Error.
type ollamaLine struct {
	Message ollamaMessage `json:"message"`
	Done    bool          `json:"done"`
	Error   string        `json:"error"`
}

// Stream implements Provider. It returns once Ollama has sent its status.
func (o *Ollama) Stream(ctx context.Context, req Request) (<-chan Event, error) {
	body, err := json.Marshal(ollamaRequest{
		Model:    req.Model,
		Messages: []ollamaMessage{{Role: "user", Content: req.Prompt}},
		Stream:   true,
		// Thinking arrives outside Content, so the gateway would see only
		// silence and could cancel a model that is working.
		Think: false,
	})
	if err != nil {
		return nil, fmt.Errorf("ollama: encode request: %w", err)
	}

	// ctx is what closes this connection when the client leaves.
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, o.BaseURL+"/api/chat", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("ollama: create request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")

	client := o.Client
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("ollama: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, statusError(resp)
	}

	events := make(chan Event)
	go func() {
		defer close(events)
		defer resp.Body.Close()
		if err := readReply(ctx, resp.Body, events); err != nil {
			send(ctx, events, Event{Kind: KindError, Err: err})
			return
		}
		send(ctx, events, Event{Kind: KindDone})
	}()
	return events, nil
}

// readReply sends a token event for each piece of text. It returns nil only if
// Ollama said that the reply is complete.
func readReply(ctx context.Context, body io.Reader, events chan<- Event) error {
	lines := bufio.NewScanner(body)
	lines.Buffer(nil, maxLineBytes)
	for lines.Scan() {
		var line ollamaLine
		if err := json.Unmarshal(lines.Bytes(), &line); err != nil {
			return fmt.Errorf("ollama: decode line: %w", err)
		}
		if line.Error != "" {
			return fmt.Errorf("ollama: %s", line.Error)
		}
		if line.Message.Content != "" {
			if !send(ctx, events, Event{Kind: KindToken, Token: line.Message.Content}) {
				return ctx.Err()
			}
		}
		if line.Done {
			return nil
		}
	}
	// Scan also stops on a failure, which only Err reports.
	if err := lines.Err(); err != nil {
		return fmt.Errorf("ollama: read reply: %w", err)
	}
	return errIncomplete
}

// statusError describes a reply that Ollama refused to start.
func statusError(resp *http.Response) error {
	var body struct {
		Error string `json:"error"`
	}
	// The body only adds detail, so a failure to read it is not reported.
	_ = json.NewDecoder(io.LimitReader(resp.Body, maxErrorBytes)).Decode(&body)
	err := fmt.Errorf("ollama: status %d: %s", resp.StatusCode, cmp.Or(body.Error, "no details"))
	switch {
	// Without a message from Ollama, a 404 more likely means a wrong BaseURL.
	case resp.StatusCode == http.StatusNotFound && body.Error != "":
		return fmt.Errorf("%w: %w", ErrModelNotFound, err)
	case resp.StatusCode == http.StatusServiceUnavailable:
		return fmt.Errorf("%w: %w", ErrOverloaded, err)
	default:
		return err
	}
}
