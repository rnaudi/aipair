// sse.go — SSE event stream client for opencode serve.
//
// opencode's GET /event endpoint returns a text/event-stream with typed events:
//   - message.part.delta — streaming text tokens
//   - message.part.updated — full part state (tool calls with status/output)
//   - session.status — idle/busy transitions
//   - permission.asked — tool needs approval
//   - server.connected — emitted on connection
//   - server.heartbeat — every 10 seconds
//
// Each SSE frame is: "data: {\"type\":\"...\",\"properties\":{...}}\n\n"
package opencode

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
)

// Event is a typed event from the opencode SSE stream.
type Event struct {
	Type       string          `json:"type"`
	Properties json.RawMessage `json:"properties"`
}

// Subscribe connects to the opencode SSE event stream and delivers events
// on the returned channel. The channel is closed when the context is cancelled
// or the connection drops.
//
// The caller should read from the channel until it is closed.
func (c *Client) Subscribe(ctx context.Context) (<-chan Event, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/event", nil)
	if err != nil {
		return nil, fmt.Errorf("create sse request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("connect sse: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("sse: status %d", resp.StatusCode)
	}

	ch := make(chan Event, 64)

	go func() {
		defer resp.Body.Close()
		defer close(ch)
		parseSSEStream(ctx, resp, ch)
	}()

	return ch, nil
}

// parseSSEStream reads SSE frames from the response body and sends parsed
// events to the channel. Returns when the context is cancelled or the
// response body is closed.
func parseSSEStream(ctx context.Context, resp *http.Response, ch chan<- Event) {
	scanner := bufio.NewScanner(resp.Body)
	// SSE lines are short JSON objects — 64KB is more than enough.
	scanner.Buffer(make([]byte, 0, 64*1024), 64*1024)

	for scanner.Scan() {
		select {
		case <-ctx.Done():
			return
		default:
		}

		line := scanner.Text()

		// SSE format: "data: {...}" lines separated by blank lines.
		// We only care about "data:" lines.
		payload, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}

		var event Event
		if err := json.Unmarshal([]byte(payload), &event); err != nil {
			// Skip malformed events — don't crash the stream.
			continue
		}

		select {
		case ch <- event:
		case <-ctx.Done():
			return
		}
	}
}
