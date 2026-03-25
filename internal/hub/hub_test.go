// hub_test.go — Tests for WebSocket hub broadcast, auth, and routing.
package hub

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rnaudi/aipair/internal/protocol"
	"github.com/rnaudi/aipair/internal/session"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
)

// dialTestHub connects a WebSocket client to the test hub and sends the
// auth handshake. Returns the authenticated connection.
func dialTestHub(t *testing.T, server *httptest.Server, sess *session.Session, name string) *websocket.Conn {
	t.Helper()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") +
		"/ws?room=" + sess.Slug +
		"&name=" + name

	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial %s: %v", name, err)
	}
	if resp.Body != nil {
		resp.Body.Close()
	}
	t.Cleanup(func() { conn.Close() })

	// Send auth handshake as first message.
	authMsg := protocol.NewAuth(sess.Password)
	data, err := authMsg.Encode()
	if err != nil {
		t.Fatalf("encode auth: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatalf("write auth: %v", err)
	}

	return conn
}

// readMessage reads one protocol.Message from the WebSocket with a timeout.
func readMessage(t *testing.T, conn *websocket.Conn) protocol.Message {
	t.Helper()
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read message: %v", err)
	}
	var msg protocol.Message
	if err := json.Unmarshal(data, &msg); err != nil {
		t.Fatalf("unmarshal message: %v", err)
	}
	return msg
}

// drainUntil reads messages until one matches the predicate, returning it.
// Discards all earlier messages (e.g. history replay). Fails on timeout.
func drainUntil(t *testing.T, conn *websocket.Conn, match func(protocol.Message) bool) protocol.Message {
	t.Helper()
	for {
		msg := readMessage(t, conn)
		if match(msg) {
			return msg
		}
	}
}

func TestHubChatBroadcast(t *testing.T) {
	t.Parallel()

	sess := session.NewSession()
	h := NewHub(sess, nil, nil, nil)
	go h.Run()
	t.Cleanup(h.Stop)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	// Connect two clients.
	alice := dialTestHub(t, server, sess, "alice")
	bob := dialTestHub(t, server, sess, "bob")

	// Drain join system messages.
	// Alice sees: "alice joined", then "bob joined"
	// Bob sees: "alice joined" (history replay), then "bob joined"
	aliceMsg1 := readMessage(t, alice)
	assert.Equal(t, protocol.TypeSystem, aliceMsg1.Type)
	assert.Contains(t, aliceMsg1.Content, "alice joined")

	aliceMsg2 := readMessage(t, alice)
	assert.Equal(t, protocol.TypeSystem, aliceMsg2.Type)
	assert.Contains(t, aliceMsg2.Content, "bob joined")

	bobJoin := drainUntil(t, bob, func(m protocol.Message) bool {
		return m.Type == protocol.TypeSystem && strings.Contains(m.Content, "bob joined")
	})
	assert.Contains(t, bobJoin.Content, "bob joined")

	// Alice sends a chat message.
	chatMsg := protocol.NewChat("alice", "hello team")
	chatData, err := chatMsg.Encode()
	assert.NoError(t, err)
	err = alice.WriteMessage(websocket.TextMessage, chatData)
	assert.NoError(t, err)

	// Bob should receive it.
	received := readMessage(t, bob)
	assert.Equal(t, protocol.TypeChat, received.Type)
	assert.Equal(t, "alice", received.User)
	assert.Equal(t, "hello team", received.Content)
}

func TestHubWrongPassword(t *testing.T) {
	t.Parallel()

	sess := session.NewSession()
	h := NewHub(sess, nil, nil, nil)
	go h.Run()
	t.Cleanup(h.Stop)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	// Connect without password in URL (post-upgrade auth now).
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") +
		"/ws?room=" + sess.Slug + "&name=eve"

	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if resp != nil && resp.Body != nil {
		resp.Body.Close()
	}
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	// Send wrong password as auth message.
	authMsg := protocol.NewAuth("wrong")
	data, err := authMsg.Encode()
	assert.NoError(t, err)
	err = conn.WriteMessage(websocket.TextMessage, data)
	assert.NoError(t, err)

	// Server should send an error and close the connection.
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, errData, err := conn.ReadMessage()
	assert.NoError(t, err)

	var errMsg protocol.Message
	assert.NoError(t, json.Unmarshal(errData, &errMsg))
	assert.Equal(t, protocol.TypeSystem, errMsg.Type)
	assert.Contains(t, errMsg.Content, "wrong password")

	// Next read should fail — connection closed by server.
	_, _, err = conn.ReadMessage()
	assert.Error(t, err)
}

func TestHubPromptRouting(t *testing.T) {
	t.Parallel()

	sess := session.NewSession()

	var receivedPrompt protocol.Message
	promptCh := make(chan struct{}, 1)

	h := NewHub(sess, func(msg protocol.Message) {
		receivedPrompt = msg
		promptCh <- struct{}{}
	}, nil, nil)
	go h.Run()
	t.Cleanup(h.Stop)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	alice := dialTestHub(t, server, sess, "alice")

	// Drain join message.
	readMessage(t, alice)

	// Send a prompt.
	prompt := protocol.NewPrompt("alice", "fix the bug")
	promptData, err := prompt.Encode()
	assert.NoError(t, err)
	err = alice.WriteMessage(websocket.TextMessage, promptData)
	assert.NoError(t, err)

	// Wait for the prompt handler to be called.
	select {
	case <-promptCh:
	case <-time.After(2 * time.Second):
		t.Fatal("prompt handler not called")
	}

	assert.Equal(t, protocol.TypePrompt, receivedPrompt.Type)
	assert.Equal(t, "alice", receivedPrompt.User)
	assert.Equal(t, "fix the bug", receivedPrompt.Content)
}

func TestHubAuthRateLimit(t *testing.T) {
	t.Parallel()

	sess := session.NewSession()
	h := NewHub(sess, nil, nil, nil)
	go h.Run()
	t.Cleanup(h.Stop)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") +
		"/ws?room=" + sess.Slug + "&name=brute"

	// Exhaust the rate limiter with failed auth attempts.
	for i := range maxAuthFailures {
		conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		if err != nil {
			t.Fatalf("dial attempt %d: %v", i, err)
		}

		authMsg := protocol.NewAuth("wrong")
		data, err := authMsg.Encode()
		if err != nil {
			t.Fatalf("encode auth attempt %d: %v", i, err)
		}
		err = conn.WriteMessage(websocket.TextMessage, data)
		assert.NoError(t, err)

		// Read error response.
		conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		// Server closes the connection after wrong password — error is expected.
		_, _, _ = conn.ReadMessage()
		conn.Close()
	}

	// Next attempt should be rejected at HTTP level (429).
	_, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	assert.Error(t, err)
	if resp != nil {
		assert.Equal(t, http.StatusTooManyRequests, resp.StatusCode)
		resp.Body.Close()
	}
}

func TestHubAbortRouting(t *testing.T) {
	t.Parallel()

	sess := session.NewSession()

	var receivedAbort protocol.Message
	abortCh := make(chan struct{}, 1)

	h := NewHub(sess, nil, func(msg protocol.Message) {
		receivedAbort = msg
		abortCh <- struct{}{}
	}, nil)
	go h.Run()
	t.Cleanup(h.Stop)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	alice := dialTestHub(t, server, sess, "alice")

	// Drain join message.
	readMessage(t, alice)

	// Send an abort message.
	abortMsg := protocol.NewAbort("alice")
	abortData, err := abortMsg.Encode()
	assert.NoError(t, err)
	err = alice.WriteMessage(websocket.TextMessage, abortData)
	assert.NoError(t, err)

	// Wait for the abort handler to be called.
	select {
	case <-abortCh:
	case <-time.After(2 * time.Second):
		t.Fatal("abort handler not called")
	}
	assert.Equal(t, protocol.TypeAbort, receivedAbort.Type)
	assert.Equal(t, "alice", receivedAbort.User)

	// Alice should also receive a system broadcast confirming the abort.
	sysMsg := readMessage(t, alice)
	assert.Equal(t, protocol.TypeSystem, sysMsg.Type)
	assert.Contains(t, sysMsg.Content, "alice aborted the agent")
}

func TestHubMessageHistoryOnJoin(t *testing.T) {
	t.Parallel()

	sess := session.NewSession()
	h := NewHub(sess, nil, nil, nil)
	go h.Run()
	t.Cleanup(h.Stop)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	// Alice joins and sends a chat message.
	alice := dialTestHub(t, server, sess, "alice")
	readMessage(t, alice) // alice joined

	chatMsg := protocol.NewChat("alice", "context for latecomers")
	chatData, err := chatMsg.Encode()
	assert.NoError(t, err)
	err = alice.WriteMessage(websocket.TextMessage, chatData)
	assert.NoError(t, err)

	// Alice reads back the chat broadcast.
	readMessage(t, alice)

	// Bob joins late — should receive the history (alice joined + chat)
	// before his own "bob joined" message.
	bob := dialTestHub(t, server, sess, "bob")

	// First message from history: "alice joined".
	bobMsg1 := readMessage(t, bob)
	assert.Equal(t, protocol.TypeSystem, bobMsg1.Type)
	assert.Contains(t, bobMsg1.Content, "alice joined")

	// Second message from history: Alice's chat.
	bobMsg2 := readMessage(t, bob)
	assert.Equal(t, protocol.TypeChat, bobMsg2.Type)
	assert.Equal(t, "context for latecomers", bobMsg2.Content)

	// Third message: Bob's own join.
	bobMsg3 := readMessage(t, bob)
	assert.Equal(t, protocol.TypeSystem, bobMsg3.Type)
	assert.Contains(t, bobMsg3.Content, "bob joined")
}

func TestHubWhoResponseListsParticipants(t *testing.T) {
	t.Parallel()

	sess := session.NewSession()
	h := NewHub(sess, nil, nil, nil)
	go h.Run()
	t.Cleanup(h.Stop)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	alice := dialTestHub(t, server, sess, "alice")
	bob := dialTestHub(t, server, sess, "bob")

	// Drain join messages.
	readMessage(t, alice) // alice joined
	readMessage(t, alice) // bob joined
	drainUntil(t, bob, func(m protocol.Message) bool {
		return m.Type == protocol.TypeSystem && strings.Contains(m.Content, "bob joined")
	})

	// Alice sends a /who request.
	whoMsg := protocol.Message{Type: protocol.TypeWho}
	whoData, err := whoMsg.Encode()
	assert.NoError(t, err)
	err = alice.WriteMessage(websocket.TextMessage, whoData)
	assert.NoError(t, err)

	// Both alice and bob should see the participant list broadcast.
	aliceResp := readMessage(t, alice)
	assert.Equal(t, protocol.TypeSystem, aliceResp.Type)
	assert.Contains(t, aliceResp.Content, "participants (2)")
	assert.Contains(t, aliceResp.Content, "alice")
	assert.Contains(t, aliceResp.Content, "bob")

	bobResp := readMessage(t, bob)
	assert.Equal(t, protocol.TypeSystem, bobResp.Type)
	assert.Contains(t, bobResp.Content, "participants (2)")
}

func TestHubChatHandlerCalled(t *testing.T) {
	t.Parallel()

	sess := session.NewSession()

	var receivedChat protocol.Message
	chatCh := make(chan struct{}, 1)

	h := NewHub(sess, nil, nil, func(msg protocol.Message) {
		receivedChat = msg
		chatCh <- struct{}{}
	})
	go h.Run()
	t.Cleanup(h.Stop)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	alice := dialTestHub(t, server, sess, "alice")
	readMessage(t, alice) // alice joined

	chatMsg := protocol.NewChat("alice", "team discussion")
	chatData, err := chatMsg.Encode()
	assert.NoError(t, err)
	err = alice.WriteMessage(websocket.TextMessage, chatData)
	assert.NoError(t, err)

	select {
	case <-chatCh:
	case <-time.After(2 * time.Second):
		t.Fatal("chat handler not called")
	}

	assert.Equal(t, protocol.TypeChat, receivedChat.Type)
	assert.Equal(t, "alice", receivedChat.User)
	assert.Equal(t, "team discussion", receivedChat.Content)
}
