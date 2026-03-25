// integration_test.go — End-to-end test: session + hub + relay + opencode API.
//
// This test exercises the full message path:
//
//	client → WebSocket → hub → relay → opencode prompt_async
//	opencode SSE → relay → hub → WebSocket → client
//
// Uses a fake opencode server that echoes prompts back as SSE delta events,
// giving us a deterministic round-trip to verify the entire pipeline.
package hub

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rnaudi/aipair/internal/opencode"
	"github.com/rnaudi/aipair/internal/protocol"
	"github.com/rnaudi/aipair/internal/relay"
	"github.com/rnaudi/aipair/internal/session"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
)

// echoOpencode is a fake opencode server that echoes received prompts back
// as SSE message.part.delta events, simulating agent output.
type echoOpencode struct {
	srv *httptest.Server

	// sseClients holds the SSE response writers so we can push events.
	mu         sync.Mutex
	sseWriters []http.ResponseWriter
	sseFlushed chan struct{} // signals when a new SSE event is flushed
}

func newEchoOpencode() *echoOpencode {
	e := &echoOpencode{
		sseFlushed: make(chan struct{}, 256),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /session/{id}/prompt_async", e.handlePrompt)
	mux.HandleFunc("GET /event", e.handleSSE)

	e.srv = httptest.NewServer(mux)
	return e
}

func (e *echoOpencode) close() {
	e.srv.Close()
}

func (e *echoOpencode) handlePrompt(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Parts []struct {
			Text string `json:"text"`
		} `json:"parts"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	// Echo each prompt part as an SSE delta event to all connected clients.
	for _, part := range body.Parts {
		e.broadcastSSE(fmt.Sprintf(`{"type":"message.part.delta","properties":{"delta":%q}}`, part.Text))
	}

	w.WriteHeader(http.StatusNoContent)
}

func (e *echoOpencode) handleSSE(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)

	e.mu.Lock()
	e.sseWriters = append(e.sseWriters, w)
	e.mu.Unlock()

	// Block until client disconnects.
	<-r.Context().Done()
}

func (e *echoOpencode) broadcastSSE(event string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, w := range e.sseWriters {
		fmt.Fprintf(w, "data: %s\n\n", event)
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
	}
	// Signal that events were flushed.
	select {
	case e.sseFlushed <- struct{}{}:
	default:
	}
}

// testStack wires up fake opencode + session + hub + relay for integration tests.
type testStack struct {
	opencode *echoOpencode
	sess     *session.Session
	hub      *Hub
	relay    *relay.Relay
	server   *httptest.Server
	cancel   func()
	wg       sync.WaitGroup
}

func newTestStack(t *testing.T) *testStack {
	t.Helper()

	oc := newEchoOpencode()

	sess := session.NewSession()
	client := opencode.NewClient(oc.srv.URL)

	var r *relay.Relay
	h := NewHub(sess, func(msg protocol.Message) {
		r.SendPrompt(msg)
	}, nil, nil)
	go h.Run()

	r = relay.NewRelay(h, client, "sess_test")

	ctx, cancel := context.WithCancel(t.Context())

	s := &testStack{
		opencode: oc,
		sess:     sess,
		hub:      h,
		relay:    r,
		cancel:   cancel,
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		r.Run(ctx)
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)
	s.server = httptest.NewServer(mux)
	t.Cleanup(s.stop)

	return s
}

func (s *testStack) stop() {
	s.cancel()
	s.wg.Wait()
	s.hub.Stop()
	s.server.Close()
	s.opencode.close()
}

func TestIntegrationPromptRoundTrip(t *testing.T) {
	t.Parallel()

	st := newTestStack(t)

	// Connect Alice.
	alice := dialTestHub(t, st.server, st.sess, "alice")

	// Drain the join system message.
	joinMsg := readMessage(t, alice)
	assert.Equal(t, protocol.TypeSystem, joinMsg.Type)
	assert.Contains(t, joinMsg.Content, "alice joined")

	// Send a prompt — the hub routes it to the relay, which sends it to
	// the fake opencode server via POST. The fake server echoes it back
	// as an SSE delta event, which the relay broadcasts as agent_output.
	prompt := protocol.NewPrompt("alice", "hello agent")
	promptData, err := prompt.Encode()
	assert.NoError(t, err)
	err = alice.WriteMessage(websocket.TextMessage, promptData)
	assert.NoError(t, err)

	// We should receive two messages:
	// 1. The prompt broadcast (so everyone sees the prompt was sent)
	// 2. The agent_output echo (from the fake opencode server)
	var msgs []protocol.Message
	for i := range 2 {
		alice.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, data, err := alice.ReadMessage()
		if err != nil {
			t.Fatalf("read message %d: %v", i, err)
		}
		var msg protocol.Message
		assert.NoError(t, json.Unmarshal(data, &msg))
		msgs = append(msgs, msg)
	}

	var gotPrompt, gotOutput bool
	for _, m := range msgs {
		switch m.Type {
		case protocol.TypePrompt:
			gotPrompt = true
			assert.Equal(t, "alice", m.User)
			assert.Equal(t, "hello agent", m.Content)
		case protocol.TypeAgentOutput:
			gotOutput = true
			assert.Equal(t, "hello agent", m.Content)
		}
	}
	assert.True(t, gotPrompt, "expected prompt broadcast")
	assert.True(t, gotOutput, "expected agent_output echo")
}

func TestIntegrationChatDoesNotReachAgent(t *testing.T) {
	t.Parallel()

	st := newTestStack(t)

	// Connect two clients.
	alice := dialTestHub(t, st.server, st.sess, "alice")
	bob := dialTestHub(t, st.server, st.sess, "bob")

	// Drain join messages. Bob receives history replay ("alice joined")
	// before his own "bob joined", so drain until we see the expected join.
	readMessage(t, alice) // alice joined
	readMessage(t, alice) // bob joined
	drainUntil(t, bob, func(m protocol.Message) bool {
		return m.Type == protocol.TypeSystem && strings.Contains(m.Content, "bob joined")
	})

	// Alice sends a chat (not a prompt) — it should broadcast to Bob
	// but NOT reach the agent (no agent_output should follow).
	chatMsg := protocol.NewChat("alice", "hey everyone")
	chatData, err := chatMsg.Encode()
	assert.NoError(t, err)
	err = alice.WriteMessage(websocket.TextMessage, chatData)
	assert.NoError(t, err)

	// Bob should receive the chat.
	received := readMessage(t, bob)
	assert.Equal(t, protocol.TypeChat, received.Type)
	assert.Equal(t, "alice", received.User)
	assert.Equal(t, "hey everyone", received.Content)

	// Alice also receives the chat broadcast.
	aliceReceived := readMessage(t, alice)
	assert.Equal(t, protocol.TypeChat, aliceReceived.Type)

	// Wait briefly — no agent_output should arrive.
	alice.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
	_, _, err = alice.ReadMessage()
	assert.Error(t, err, "expected timeout, no agent_output for chat messages")
}

func TestIntegrationTwoClientsSeeAgentOutput(t *testing.T) {
	t.Parallel()

	st := newTestStack(t)

	// Connect Alice and Bob.
	alice := dialTestHub(t, st.server, st.sess, "alice")
	bob := dialTestHub(t, st.server, st.sess, "bob")

	// Drain join messages. Bob receives history replay before his own join.
	readMessage(t, alice) // alice joined
	readMessage(t, alice) // bob joined
	drainUntil(t, bob, func(m protocol.Message) bool {
		return m.Type == protocol.TypeSystem && strings.Contains(m.Content, "bob joined")
	})

	// Alice sends a prompt.
	prompt := protocol.NewPrompt("alice", "ping")
	promptData, err := prompt.Encode()
	assert.NoError(t, err)
	err = alice.WriteMessage(websocket.TextMessage, promptData)
	assert.NoError(t, err)

	// Both Alice and Bob should see the prompt broadcast AND the agent echo.
	collectMessages := func(conn *websocket.Conn, n int) []protocol.Message {
		var out []protocol.Message
		for range n {
			conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			_, data, err := conn.ReadMessage()
			if err != nil {
				t.Fatalf("read: %v", err)
			}
			var msg protocol.Message
			assert.NoError(t, json.Unmarshal(data, &msg))
			out = append(out, msg)
		}
		return out
	}

	aliceMsgs := collectMessages(alice, 2)
	bobMsgs := collectMessages(bob, 2)

	checkHasTypes := func(msgs []protocol.Message, who string) {
		types := make(map[string]bool)
		for _, m := range msgs {
			types[m.Type] = true
		}
		assert.True(t, types[protocol.TypePrompt], "%s should see prompt", who)
		assert.True(t, types[protocol.TypeAgentOutput], "%s should see agent_output", who)
	}
	checkHasTypes(aliceMsgs, "alice")
	checkHasTypes(bobMsgs, "bob")
}
