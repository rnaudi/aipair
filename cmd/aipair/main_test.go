// main_test.go — Tests for connWriter and routeInput.
package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rnaudi/aipair/internal/protocol"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
)

// dialTestWS upgrades an httptest server to a WebSocket connection.
func dialTestWS(t *testing.T) (*websocket.Conn, *websocket.Conn, func()) {
	t.Helper()

	var serverConn *websocket.Conn
	ready := make(chan struct{})
	upgrader := websocket.Upgrader{}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var err error
		serverConn, err = upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade: %v", err)
		}
		close(ready)
	}))

	wsURL := "ws" + srv.URL[len("http"):]
	clientConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		srv.Close()
		t.Fatalf("dial: %v", err)
	}

	<-ready

	cleanup := func() {
		clientConn.Close()
		serverConn.Close()
		srv.Close()
	}

	return clientConn, serverConn, cleanup
}

func TestConnWriterWriteDelivers(t *testing.T) {
	t.Parallel()

	clientConn, serverConn, cleanup := dialTestWS(t)
	defer cleanup()

	cw := &connWriter{}
	cw.set(clientConn)

	err := cw.write([]byte("hello"))
	assert.NoError(t, err)

	_, data, err := serverConn.ReadMessage()
	assert.NoError(t, err)
	assert.Equal(t, "hello", string(data))
}

func TestConnWriterWriteWithoutConnectionFails(t *testing.T) {
	t.Parallel()

	cw := &connWriter{}
	err := cw.write([]byte("hello"))
	assert.Error(t, err)
}

func TestConnWriterCloseStopsWrites(t *testing.T) {
	t.Parallel()

	clientConn, _, cleanup := dialTestWS(t)
	defer cleanup()

	cw := &connWriter{}
	cw.set(clientConn)
	cw.close()

	assert.True(t, cw.isClosed())
}

func TestConnWriterSetNilClearsConnection(t *testing.T) {
	t.Parallel()

	clientConn, _, cleanup := dialTestWS(t)
	defer cleanup()

	cw := &connWriter{}
	cw.set(clientConn)
	cw.set(nil)

	err := cw.write([]byte("hello"))
	assert.Error(t, err)
}

func TestRouteInputChat(t *testing.T) {
	t.Parallel()

	msg, ok := routeInput("alice", "hello team")
	assert.True(t, ok)
	assert.Equal(t, protocol.TypeChat, msg.Type)
	assert.Equal(t, "hello team", msg.Content)
	assert.Equal(t, "alice", msg.User)
}

func TestRouteInputPrompt(t *testing.T) {
	t.Parallel()

	msg, ok := routeInput("bob", "!fix the bug")
	assert.True(t, ok)
	assert.Equal(t, protocol.TypePrompt, msg.Type)
	assert.Equal(t, "fix the bug", msg.Content)
}

func TestRouteInputAbort(t *testing.T) {
	t.Parallel()

	msg, ok := routeInput("alice", "!abort")
	assert.True(t, ok)
	assert.Equal(t, protocol.TypeAbort, msg.Type)
}

func TestRouteInputWho(t *testing.T) {
	t.Parallel()

	msg, ok := routeInput("alice", "/who")
	assert.True(t, ok)
	assert.Equal(t, protocol.TypeWho, msg.Type)
}

func TestRouteInputEmptyLine(t *testing.T) {
	t.Parallel()

	_, ok := routeInput("alice", "")
	assert.False(t, ok)
}

func TestRouteInputHelp(t *testing.T) {
	t.Parallel()

	// /help is handled locally, returns false.
	_, ok := routeInput("alice", "/help")
	assert.False(t, ok)
}
