// relay_test.go — Tests for the opencode ↔ hub bridge.
package relay

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/rnaudi/aipair/internal/opencode"
	"github.com/rnaudi/aipair/internal/protocol"

	"github.com/stretchr/testify/assert"
)

// fakeBroadcaster collects all messages sent by the relay.
// The notify channel signals each time a new message arrives.
type fakeBroadcaster struct {
	mu     sync.Mutex
	msgs   []protocol.Message
	notify chan struct{}
}

func newFakeBroadcaster() *fakeBroadcaster {
	return &fakeBroadcaster{notify: make(chan struct{}, 256)}
}

func (b *fakeBroadcaster) BroadcastMessage(msg protocol.Message) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.msgs = append(b.msgs, msg)
	select {
	case b.notify <- struct{}{}:
	default:
	}
}

func (b *fakeBroadcaster) messages() []protocol.Message {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]protocol.Message, len(b.msgs))
	copy(out, b.msgs)
	return out
}

// waitForMessages blocks until at least n messages are collected or ctx expires.
func (b *fakeBroadcaster) waitForMessages(ctx context.Context, t *testing.T, n int) []protocol.Message {
	t.Helper()
	for {
		msgs := b.messages()
		if len(msgs) >= n {
			return msgs
		}
		select {
		case <-b.notify:
		case <-ctx.Done():
			msgs = b.messages()
			t.Fatalf("timed out waiting for %d messages, got %d", n, len(msgs))
			return msgs
		}
	}
}

// relayEnv bundles the objects created by startRelay.
type relayEnv struct {
	fake   *fakeOpencode
	bc     *fakeBroadcaster
	relay  *Relay
	ctx    context.Context
	cancel context.CancelFunc
}

// startRelay spins up a fakeOpencode, broadcaster, and relay. The relay's
// Run goroutine and cleanup are registered via t.Cleanup.
func startRelay(t *testing.T) relayEnv {
	t.Helper()

	fake := newFakeOpencode()
	bc := newFakeBroadcaster()
	c := opencode.NewClient(fake.url())
	r := NewRelay(bc, c, "sess_1")

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		wg.Wait()
		fake.close()
	})

	return relayEnv{fake: fake, bc: bc, relay: r, ctx: ctx, cancel: cancel}
}

// fakeOpencode is an httptest server that emulates the opencode serve API.
// Tests configure which SSE events to send and can inspect received prompts.
type fakeOpencode struct {
	srv *httptest.Server

	mu           sync.Mutex
	prompts      []string
	promptNotify chan struct{}
	permReplies  []string
	permReplyWg  sync.WaitGroup

	// sseConnected is closed when the relay's SSE client connects.
	sseConnected chan struct{}

	// sseEvents are sent to the SSE client. The channel is closed when the
	// test is done sending events.
	sseEvents chan string
}

func newFakeOpencode() *fakeOpencode {
	f := &fakeOpencode{
		promptNotify: make(chan struct{}, 64),
		sseConnected: make(chan struct{}),
		sseEvents:    make(chan string, 64),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /session/{id}/prompt_async", f.handlePrompt)
	mux.HandleFunc("POST /permission/{id}/reply", f.handlePermReply)
	mux.HandleFunc("GET /event", f.handleSSE)

	f.srv = httptest.NewServer(mux)
	return f
}

func (f *fakeOpencode) close() {
	f.srv.Close()
}

func (f *fakeOpencode) url() string {
	return f.srv.URL
}

func (f *fakeOpencode) handlePrompt(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"parts"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	for _, p := range body.Parts {
		f.prompts = append(f.prompts, p.Text)
	}
	f.mu.Unlock()

	select {
	case f.promptNotify <- struct{}{}:
	default:
	}

	w.WriteHeader(http.StatusNoContent)
}

func (f *fakeOpencode) handlePermReply(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Reply string `json:"reply"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	f.mu.Lock()
	f.permReplies = append(f.permReplies, body.Reply)
	f.mu.Unlock()
	f.permReplyWg.Done()
	w.WriteHeader(http.StatusOK)
}

func (f *fakeOpencode) handleSSE(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	flusher := w.(http.Flusher)

	// Signal that the SSE connection is established.
	close(f.sseConnected)

	for {
		select {
		case ev, ok := <-f.sseEvents:
			if !ok {
				return
			}
			fmt.Fprintf(w, "data: %s\n\n", ev)
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

// sendEvent queues an SSE event to be delivered to the relay.
func (f *fakeOpencode) sendEvent(eventType string, properties string) {
	ev := fmt.Sprintf(`{"type":%q,"properties":%s}`, eventType, properties)
	f.sseEvents <- ev
}

// receivedPrompts returns a copy of all received prompt texts.
func (f *fakeOpencode) receivedPrompts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.prompts))
	copy(out, f.prompts)
	return out
}

// waitForPrompts blocks until at least n prompts are received or ctx expires.
func (f *fakeOpencode) waitForPrompts(ctx context.Context, t *testing.T, n int) []string {
	t.Helper()
	for {
		prompts := f.receivedPrompts()
		if len(prompts) >= n {
			return prompts
		}
		select {
		case <-f.promptNotify:
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %d prompts, got %d", n, len(f.receivedPrompts()))
			return nil
		}
	}
}

func TestRelayDeltaBroadcast(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	env.fake.sendEvent("message.part.delta", `{"delta":"hello "}`)
	env.fake.sendEvent("message.part.delta", `{"delta":"world"}`)

	msgs := env.bc.waitForMessages(env.ctx, t, 2)
	assert.Equal(t, protocol.TypeAgentOutput, msgs[0].Type)
	assert.Equal(t, "hello ", msgs[0].Content)
	assert.Equal(t, "world", msgs[1].Content)
}

func TestRelayToolCallBroadcast(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	env.fake.sendEvent("message.part.updated", `{"type":"tool-call","name":"Read","status":"running"}`)
	env.fake.sendEvent("message.part.updated", `{"type":"tool-call","name":"Read","status":"completed","output":"file contents here"}`)

	msgs := env.bc.waitForMessages(env.ctx, t, 2)
	assert.Equal(t, "[tool] Read: running", msgs[0].Content)
	assert.Equal(t, "[tool] Read: completed | file contents here", msgs[1].Content)
}

func TestRelayToolCallTextPartIgnored(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	// Text part updates are ignored (handled by deltas).
	env.fake.sendEvent("message.part.updated", `{"type":"text","content":"some text"}`)
	// Send a delta after to verify ordering — only the delta should appear.
	env.fake.sendEvent("message.part.delta", `{"delta":"real output"}`)

	msgs := env.bc.waitForMessages(env.ctx, t, 1)
	assert.Equal(t, "real output", msgs[0].Content)
}

func TestRelayPermissionAutoApprove(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	// Expect one permission reply.
	env.fake.permReplyWg.Add(1)
	env.fake.sendEvent("permission.asked", `{"id":"perm_abc"}`)

	// Wait for the relay to auto-reply.
	env.fake.permReplyWg.Wait()

	env.fake.mu.Lock()
	assert.Equal(t, []string{"always"}, env.fake.permReplies)
	env.fake.mu.Unlock()
}

func TestRelaySendPrompt(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	// Wait for the relay to connect to SSE before sending the prompt.
	<-env.fake.sseConnected
	env.relay.SendPrompt(protocol.NewPrompt("alice", "fix the bug"))

	prompts := env.fake.waitForPrompts(env.ctx, t, 1)
	assert.Equal(t, "fix the bug", prompts[0])
}

func TestRelayEmptyPromptIgnored(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	// Wait for the relay to connect to SSE before sending prompts.
	<-env.fake.sseConnected

	// Empty prompt should be skipped.
	env.relay.SendPrompt(protocol.NewPrompt("alice", ""))
	env.relay.SendPrompt(protocol.NewPrompt("alice", "real prompt"))

	prompts := env.fake.waitForPrompts(env.ctx, t, 1)
	assert.Equal(t, "real prompt", prompts[0])
}

func TestRelayContextCancellation(t *testing.T) {
	t.Parallel()

	fake := newFakeOpencode()
	defer fake.close()

	bc := newFakeBroadcaster()
	c := opencode.NewClient(fake.url())
	r := NewRelay(bc, c, "sess_1")

	ctx, cancel := context.WithCancel(t.Context())

	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()

	// Cancel immediately — Run should return promptly.
	cancel()

	select {
	case <-done:
		// Run returned — good.
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return after context cancellation")
	}
}

func TestRelayEmptyDeltaIgnored(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	// Empty delta should be skipped.
	env.fake.sendEvent("message.part.delta", `{"delta":""}`)
	env.fake.sendEvent("message.part.delta", `{"delta":"visible"}`)

	msgs := env.bc.waitForMessages(env.ctx, t, 1)
	assert.Equal(t, "visible", msgs[0].Content)
}

func TestRelayAbort(t *testing.T) {
	t.Parallel()

	// Track abort calls to the fake opencode server.
	abortCh := make(chan string, 1)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /session/{id}/abort", func(w http.ResponseWriter, r *http.Request) {
		abortCh <- r.PathValue("id")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /event", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		<-r.Context().Done()
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	bc := newFakeBroadcaster()
	c := opencode.NewClient(srv.URL)
	r := NewRelay(bc, c, "sess_abort")

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.Run(ctx)
	}()

	r.Abort(t.Context())

	select {
	case id := <-abortCh:
		assert.Equal(t, "sess_abort", id)
	case <-time.After(3 * time.Second):
		t.Fatal("abort not called on opencode server")
	}

	cancel()
	wg.Wait()
}

func TestRelayRecordChat(t *testing.T) {
	t.Parallel()

	bc := newFakeBroadcaster()
	// Client and session ID are unused — we're testing the buffer directly.
	r := NewRelay(bc, opencode.NewClient("http://unused"), "s")

	r.RecordChat(protocol.NewChat("alice", "first"))
	r.RecordChat(protocol.NewChat("bob", "second"))

	r.mu.Lock()
	assert.Len(t, r.chatHistory, 2)
	assert.Equal(t, "first", r.chatHistory[0].Content)
	assert.Equal(t, "second", r.chatHistory[1].Content)
	r.mu.Unlock()
}

func TestRelayRecordChatCapacity(t *testing.T) {
	t.Parallel()

	bc := newFakeBroadcaster()
	r := NewRelay(bc, opencode.NewClient("http://unused"), "s")

	// Fill beyond chatContextSize to verify eviction.
	for i := range chatContextSize + 5 {
		r.RecordChat(protocol.NewChat("user", fmt.Sprintf("msg-%d", i)))
	}

	r.mu.Lock()
	assert.Len(t, r.chatHistory, chatContextSize)
	// The oldest messages should have been evicted.
	assert.Equal(t, "msg-5", r.chatHistory[0].Content)
	r.mu.Unlock()
}

func TestRelayBuildPromptWithContext(t *testing.T) {
	t.Parallel()

	bc := newFakeBroadcaster()
	r := NewRelay(bc, opencode.NewClient("http://unused"), "s")

	r.RecordChat(protocol.NewChat("alice", "let's fix the auth bug"))
	r.RecordChat(protocol.NewChat("bob", "good idea, check session.go"))

	enriched := r.buildPromptWithContext("alice", "fix the auth bug in session.go")

	assert.Contains(t, enriched, "[Team discussion for context]")
	assert.Contains(t, enriched, "alice: let's fix the auth bug")
	assert.Contains(t, enriched, "bob: good idea, check session.go")
	assert.Contains(t, enriched, "[Prompt from alice]")
	assert.Contains(t, enriched, "fix the auth bug in session.go")
}

func TestRelayBuildPromptWithContextClearsHistory(t *testing.T) {
	t.Parallel()

	bc := newFakeBroadcaster()
	r := NewRelay(bc, opencode.NewClient("http://unused"), "s")

	r.RecordChat(protocol.NewChat("alice", "some discussion"))

	// First call should include context.
	first := r.buildPromptWithContext("alice", "do something")
	assert.Contains(t, first, "[Team discussion for context]")

	// Second call should return raw prompt — history was cleared.
	second := r.buildPromptWithContext("alice", "do another thing")
	assert.Equal(t, "do another thing", second)
}

func TestRelayBuildPromptWithContextNoChat(t *testing.T) {
	t.Parallel()

	bc := newFakeBroadcaster()
	r := NewRelay(bc, opencode.NewClient("http://unused"), "s")

	// No chat recorded — should return the raw prompt text.
	result := r.buildPromptWithContext("alice", "just a prompt")
	assert.Equal(t, "just a prompt", result)
}

func TestRelaySendPromptWithChatContext(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	<-env.fake.sseConnected

	// Record some chat, then send a prompt.
	env.relay.RecordChat(protocol.NewChat("bob", "check the tests"))
	env.relay.SendPrompt(protocol.NewPrompt("alice", "run the tests"))

	prompts := env.fake.waitForPrompts(env.ctx, t, 1)
	// The prompt should contain the chat context.
	assert.Contains(t, prompts[0], "[Team discussion for context]")
	assert.Contains(t, prompts[0], "bob: check the tests")
	assert.Contains(t, prompts[0], "[Prompt from alice]")
	assert.Contains(t, prompts[0], "run the tests")
}

func TestRelaySessionStatusBusy(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	env.fake.sendEvent("session.status", `{"type":"busy"}`)

	msgs := env.bc.waitForMessages(env.ctx, t, 1)
	assert.Equal(t, protocol.TypeSystem, msgs[0].Type)
	assert.Equal(t, "agent is working...", msgs[0].Content)
	assert.True(t, env.relay.IsBusy())
}

func TestRelaySessionStatusIdleAfterBusy(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	// Transition: idle → busy → idle.
	env.fake.sendEvent("session.status", `{"type":"busy"}`)
	env.bc.waitForMessages(env.ctx, t, 1)

	env.fake.sendEvent("session.status", `{"type":"idle"}`)
	msgs := env.bc.waitForMessages(env.ctx, t, 2)
	assert.Equal(t, "agent is idle", msgs[1].Content)
	assert.False(t, env.relay.IsBusy())
}

func TestRelaySessionStatusNoDuplicateBroadcast(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	// Two consecutive busy events — should only broadcast once.
	env.fake.sendEvent("session.status", `{"type":"busy"}`)
	env.bc.waitForMessages(env.ctx, t, 1)
	env.fake.sendEvent("session.status", `{"type":"busy"}`)

	// Send a delta to verify ordering — only the busy message + delta should exist.
	env.fake.sendEvent("message.part.delta", `{"delta":"output"}`)
	msgs := env.bc.waitForMessages(env.ctx, t, 2)
	assert.Equal(t, "agent is working...", msgs[0].Content)
	assert.Equal(t, protocol.TypeAgentOutput, msgs[1].Type)
}

func TestRelayPromptWhileBusyShowsQueuedMessage(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	<-env.fake.sseConnected

	// Set the agent to busy.
	env.fake.sendEvent("session.status", `{"type":"busy"}`)
	env.bc.waitForMessages(env.ctx, t, 1) // "agent is working..."

	// Send a prompt while busy.
	env.relay.SendPrompt(protocol.NewPrompt("alice", "do something"))

	// Should see: "queued" system message, then the prompt reaches opencode.
	msgs := env.bc.waitForMessages(env.ctx, t, 2)
	assert.Equal(t, protocol.TypeSystem, msgs[1].Type)
	assert.Contains(t, msgs[1].Content, "agent is busy")
	assert.Contains(t, msgs[1].Content, "alice")
	assert.Contains(t, msgs[1].Content, "queued")

	prompts := env.fake.waitForPrompts(env.ctx, t, 1)
	assert.Equal(t, "do something", prompts[0])
}

func TestRelayPromptWhileIdleNoQueuedMessage(t *testing.T) {
	t.Parallel()
	env := startRelay(t)

	<-env.fake.sseConnected

	// Agent is idle (default). Send a prompt — no "queued" message expected.
	env.relay.SendPrompt(protocol.NewPrompt("alice", "do something"))

	prompts := env.fake.waitForPrompts(env.ctx, t, 1)
	assert.Equal(t, "do something", prompts[0])

	// Only the prompt should have been sent — no system "queued" messages.
	msgs := env.bc.messages()
	for _, m := range msgs {
		assert.NotContains(t, m.Content, "queued")
	}
}
