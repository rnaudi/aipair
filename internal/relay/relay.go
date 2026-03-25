// relay.go — Bridge between an opencode serve instance and the WebSocket hub.
//
// Design: The relay owns two goroutines:
//   - eventPump: consumes the opencode SSE event stream, broadcasts events
//     to all WebSocket participants as agent_output messages
//   - promptPump: receives prompt messages from the hub, sends them to
//     opencode via HTTP POST
//
// Event mapping:
//   - message.part.delta  → TypeAgentOutput with the text delta
//   - message.part.updated (tool parts) → TypeAgentOutput with formatted status
//   - session.status      → tracked internally (busy/idle)
//   - permission.asked    → auto-replies with "always"
//
// Prompts are queued in a channel and sent one at a time via the async
// prompt endpoint. The relay does not wait for the agent to finish before
// accepting the next prompt — opencode handles queuing internally.
package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rnaudi/aipair/internal/opencode"
	"github.com/rnaudi/aipair/internal/protocol"
)

// Broadcaster is the interface the relay uses to send messages to all clients.
// Satisfied by *hub.Hub.
type Broadcaster interface {
	BroadcastMessage(msg protocol.Message)
}

const (
	// Maximum number of recent chat messages prepended to prompts as context.
	chatContextSize = 10
)

// Relay bridges an opencode serve instance with the WebSocket hub.
type Relay struct {
	client    *opencode.Client
	sessionID string
	hub       Broadcaster
	prompts   chan protocol.Message

	// chatHistory buffers recent chat messages for prompt context injection.
	// Protected by mu.
	mu          sync.Mutex
	chatHistory []protocol.Message

	// busy tracks whether the agent is currently processing.
	// Independent of chatHistory — uses atomic for lock-free reads.
	busy atomic.Bool
}

// NewRelay creates a relay connecting the opencode session to the hub.
func NewRelay(hub Broadcaster, client *opencode.Client, sessionID string) *Relay {
	return &Relay{
		hub:       hub,
		client:    client,
		sessionID: sessionID,
		prompts:   make(chan protocol.Message, 64),
	}
}

// SendPrompt queues a prompt message to be sent to opencode.
func (r *Relay) SendPrompt(msg protocol.Message) {
	r.prompts <- msg
}

// Abort cancels any active processing in the opencode session.
// Uses a 5s child timeout derived from the parent context so callers
// don't block indefinitely.
func (r *Relay) Abort(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := r.client.Abort(ctx, r.sessionID); err != nil {
		log.Printf("relay: abort: %v", err)
	}
}

// RecordChat records a chat message for later injection into prompt context.
func (r *Relay) RecordChat(msg protocol.Message) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.chatHistory = append(r.chatHistory, msg)
	if len(r.chatHistory) > chatContextSize {
		r.chatHistory = r.chatHistory[len(r.chatHistory)-chatContextSize:]
	}
}

// IsBusy returns whether the agent is currently processing.
func (r *Relay) IsBusy() bool {
	return r.busy.Load()
}

// buildPromptWithContext prepends recent chat messages to the prompt text.
// Returns the original text if there's no chat history.
func (r *Relay) buildPromptWithContext(promptUser, promptText string) string {
	r.mu.Lock()
	defer r.mu.Unlock()

	if len(r.chatHistory) == 0 {
		return promptText
	}

	var b strings.Builder
	b.WriteString("[Team discussion for context]\n")
	for _, msg := range r.chatHistory {
		b.WriteString(fmt.Sprintf("%s: %s\n", msg.User, msg.Content))
	}
	b.WriteString("\n[Prompt from " + promptUser + "]\n")
	b.WriteString(promptText)

	// Clear the chat history after injecting it — don't repeat old context
	// in subsequent prompts.
	r.chatHistory = r.chatHistory[:0]

	return b.String()
}

// Run starts the relay's goroutines and blocks until ctx is cancelled.
// Connects to the opencode SSE stream and processes events.
func (r *Relay) Run(ctx context.Context) {
	var wg sync.WaitGroup

	wg.Add(2)
	go func() {
		defer wg.Done()
		r.eventPump(ctx)
	}()
	go func() {
		defer wg.Done()
		r.promptPump(ctx)
	}()

	wg.Wait()
}

// eventPump connects to the SSE stream and broadcasts events.
// Subscribes inside the goroutine so promptPump can start concurrently.
func (r *Relay) eventPump(ctx context.Context) {
	events, err := r.client.Subscribe(ctx)
	if err != nil {
		log.Printf("relay: subscribe to SSE: %v", err)
		return
	}

	for {
		select {
		case <-ctx.Done():
			return
		case ev, ok := <-events:
			if !ok {
				return
			}
			r.handleEvent(ctx, ev)
		}
	}
}

// handleEvent processes a single SSE event and broadcasts the appropriate
// protocol message to WebSocket participants.
func (r *Relay) handleEvent(ctx context.Context, ev opencode.Event) {
	switch ev.Type {
	case "message.part.delta":
		r.handleDelta(ev)
	case "message.part.updated":
		r.handlePartUpdated(ev)
	case "permission.asked":
		r.handlePermission(ctx, ev)
	case "session.status":
		r.handleSessionStatus(ev)
	case "server.connected", "server.heartbeat":
		// Internal bookkeeping events — no broadcast.
	}
}

// deltaData is the parsed payload for message.part.delta events.
type deltaData struct {
	Delta string `json:"delta"`
}

func (r *Relay) handleDelta(ev opencode.Event) {
	var d deltaData
	if err := json.Unmarshal(ev.Properties, &d); err != nil {
		return
	}
	if d.Delta == "" {
		return
	}
	r.hub.BroadcastMessage(protocol.NewAgentOutput(d.Delta))
}

// statusData is the parsed payload for session.status events.
type statusData struct {
	Type string `json:"type"` // "busy" or "idle"
}

func (r *Relay) handleSessionStatus(ev opencode.Event) {
	var d statusData
	if err := json.Unmarshal(ev.Properties, &d); err != nil {
		return
	}

	wasBusy := r.busy.Load()
	nowBusy := d.Type == "busy"
	r.busy.Store(nowBusy)

	// Only broadcast on state transitions to avoid noise.
	if nowBusy && !wasBusy {
		r.hub.BroadcastMessage(protocol.NewSystem("agent is working..."))
	} else if !nowBusy && wasBusy {
		r.hub.BroadcastMessage(protocol.NewSystem("agent is idle"))
	}
}

// partData is the parsed payload for message.part.updated events.
// Only tool-call parts are interesting — text parts are already handled by deltas.
type partData struct {
	Type   string `json:"type"`
	Name   string `json:"name,omitempty"`
	Status string `json:"status,omitempty"`
	Input  string `json:"input,omitempty"`
	Output string `json:"output,omitempty"`
}

func (r *Relay) handlePartUpdated(ev opencode.Event) {
	var d partData
	if err := json.Unmarshal(ev.Properties, &d); err != nil {
		return
	}

	if d.Type != "tool-call" {
		return
	}

	text := formatToolCall(d)
	if text == "" {
		return
	}
	r.hub.BroadcastMessage(protocol.NewAgentOutput(text))
}

// formatToolCall produces a human-readable summary of a tool call update.
func formatToolCall(d partData) string {
	switch d.Status {
	case "running":
		return fmt.Sprintf("[tool] %s: running", d.Name)
	case "completed":
		summary := d.Output
		if len(summary) > 200 {
			summary = summary[:200] + "..."
		}
		return fmt.Sprintf("[tool] %s: completed | %s", d.Name, summary)
	case "error":
		return fmt.Sprintf("[tool] %s: error | %s", d.Name, d.Output)
	default:
		return ""
	}
}

// permData is the parsed payload for permission.asked events.
type permData struct {
	ID string `json:"id"`
}

func (r *Relay) handlePermission(ctx context.Context, ev opencode.Event) {
	var d permData
	if err := json.Unmarshal(ev.Properties, &d); err != nil {
		log.Printf("relay: parse permission event: %v", err)
		return
	}
	if d.ID == "" {
		return
	}

	// Auto-approve all permissions — the session was created with full access.
	if err := r.client.ReplyPermission(ctx, d.ID, "always"); err != nil {
		log.Printf("relay: reply permission %s: %v", d.ID, err)
	}
}

// promptPump reads prompt messages from the channel and sends them to opencode.
// Prepends recent chat messages as context so the AI sees the human discussion.
// If the agent is busy, broadcasts a "queued" message so participants know.
func (r *Relay) promptPump(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case msg := <-r.prompts:
			content := msg.Content
			if content == "" {
				continue
			}
			if r.IsBusy() {
				r.hub.BroadcastMessage(protocol.NewSystem(
					fmt.Sprintf("agent is busy — prompt from %s queued", msg.User)))
			}
			enriched := r.buildPromptWithContext(msg.User, content)
			if err := r.client.SendPrompt(ctx, r.sessionID, enriched); err != nil {
				log.Printf("relay: send prompt: %v", err)
			}
		}
	}
}
