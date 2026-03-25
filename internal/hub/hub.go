// hub.go — WebSocket hub with room-scoped broadcast.
//
// Design: The hub uses a single goroutine (Run) to serialize all state
// mutations: register, unregister, and broadcast. Clients have two
// goroutines each: readPump reads from the WebSocket and sends to the
// hub, writePump drains the send channel to the WebSocket. This is the
// standard gorilla/websocket chat pattern.
//
// Authentication: After WebSocket upgrade, the client must send an auth
// message as the very first message. The password is validated server-side
// with rate limiting per IP. This keeps credentials out of URL query params.
//
// Why: A channel-based event loop avoids mutex contention on the client
// map and makes the broadcast path simple and predictable.
package hub

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/rnaudi/aipair/internal/protocol"
	"github.com/rnaudi/aipair/internal/session"

	"github.com/gorilla/websocket"
)

const (
	writeWait         = 10 * time.Second
	pongWait          = 60 * time.Second
	pingPeriod        = (pongWait * 9) / 10 // Must be < pongWait.
	maxMessageSize    = 8192
	sendBufSize       = 256
	authTimeout       = 5 * time.Second
	maxAuthFailures   = 5
	authFailureWindow = time.Minute
)

// authLimiter tracks failed auth attempts per IP to prevent brute-force.
type authLimiter struct {
	mu       sync.Mutex
	failures map[string][]time.Time
}

func newAuthLimiter() *authLimiter {
	return &authLimiter{failures: make(map[string][]time.Time)}
}

// check returns true if the IP is allowed to attempt auth. Prunes old entries.
func (l *authLimiter) check(ip string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	cutoff := time.Now().Add(-authFailureWindow)
	recent := l.failures[ip]

	// Prune expired entries.
	n := 0
	for _, t := range recent {
		if t.After(cutoff) {
			recent[n] = t
			n++
		}
	}
	l.failures[ip] = recent[:n]

	return n < maxAuthFailures
}

// record adds a failed auth attempt for the given IP.
func (l *authLimiter) record(ip string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failures[ip] = append(l.failures[ip], time.Now())
}

// MessageHandler is called when a client sends a message the hub routes
// externally (prompts, aborts, chats).
type MessageHandler func(msg protocol.Message)

const (
	// Maximum number of messages retained in the history ring buffer.
	// New clients receive this backlog on join.
	historySize = 100
)

// Hub maintains the set of active clients and broadcasts messages.
type Hub struct {
	session    *session.Session
	clients    map[*Client]bool
	broadcast  chan []byte
	register   chan *Client
	unregister chan *Client
	onPrompt   MessageHandler
	onAbort    MessageHandler
	onChat     MessageHandler
	done       chan struct{}
	limiter    *authLimiter

	// history is a ring buffer of recent encoded messages sent to late joiners.
	// Only mutated inside Run() — no lock needed.
	history [][]byte

	// mu protects clients for read access from outside Run().
	mu sync.RWMutex
}

// NewHub creates a new hub for the given session.
// All handlers are optional (nil is safe). Prompts, aborts, and chats from
// clients are routed to the corresponding handler; pass nil to ignore.
func NewHub(s *session.Session, onPrompt MessageHandler, onAbort MessageHandler, onChat MessageHandler) *Hub {
	return &Hub{
		session:    s,
		clients:    make(map[*Client]bool),
		broadcast:  make(chan []byte, 256),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		onPrompt:   onPrompt,
		onAbort:    onAbort,
		onChat:     onChat,
		done:       make(chan struct{}),
		limiter:    newAuthLimiter(),
		history:    make([][]byte, 0, historySize),
	}
}

// Run starts the hub's main event loop. Blocks until Stop() is called.
func (h *Hub) Run() {
	for {
		select {
		case <-h.done:
			h.mu.Lock()
			for client := range h.clients {
				close(client.send)
				delete(h.clients, client)
			}
			h.mu.Unlock()
			return

		case client := <-h.register:
			// Send message history to the new client so they have context.
			for _, histMsg := range h.history {
				select {
				case client.send <- histMsg:
				default:
					// Client buffer full — skip old messages rather than block.
				}
			}

			h.mu.Lock()
			h.clients[client] = true
			h.mu.Unlock()

			h.session.AddParticipant(client.name)

			sysMsg := protocol.NewSystem(fmt.Sprintf("%s joined", client.name))
			h.BroadcastMessage(sysMsg)

		case client := <-h.unregister:
			h.mu.Lock()
			if _, ok := h.clients[client]; ok {
				delete(h.clients, client)
				close(client.send)
			}
			h.mu.Unlock()

			h.session.RemoveParticipant(client.name)

			sysMsg := protocol.NewSystem(fmt.Sprintf("%s left", client.name))
			h.BroadcastMessage(sysMsg)

		case message := <-h.broadcast:
			// Append to history ring buffer.
			if len(h.history) >= historySize {
				// Shift left by 1 to evict the oldest entry.
				copy(h.history, h.history[1:])
				h.history[len(h.history)-1] = message
			} else {
				h.history = append(h.history, message)
			}

			// Two-phase send: collect slow clients under RLock, then
			// upgrade to Lock for eviction. A single RLock pass with
			// delete() would race with concurrent RLock readers
			// (ClientNames, ClientCount).
			h.mu.RLock()
			var evict []*Client
			for client := range h.clients {
				select {
				case client.send <- message:
				default:
					evict = append(evict, client)
				}
			}
			h.mu.RUnlock()

			if len(evict) > 0 {
				h.mu.Lock()
				for _, client := range evict {
					close(client.send)
					delete(h.clients, client)
				}
				h.mu.Unlock()
			}
		}
	}
}

// Stop signals the hub's Run loop to exit and closes all client connections.
func (h *Hub) Stop() {
	close(h.done)
}

// BroadcastMessage encodes and broadcasts a protocol message to all clients.
func (h *Hub) BroadcastMessage(msg protocol.Message) {
	data, err := msg.Encode()
	if err != nil {
		log.Printf("encode broadcast message: %v", err)
		return
	}
	h.broadcast <- data
}

// BroadcastRaw sends raw bytes to all clients.
func (h *Hub) BroadcastRaw(data []byte) {
	h.broadcast <- data
}

// HandleWebSocket handles WebSocket upgrade requests.
// Query params: room (slug), name. Password is sent as the first message
// after upgrade to keep credentials out of URLs.
func (h *Hub) HandleWebSocket(w http.ResponseWriter, r *http.Request) {
	room := r.URL.Query().Get("room")
	name := r.URL.Query().Get("name")

	if room != h.session.Slug {
		http.Error(w, "room not found", http.StatusNotFound)
		return
	}

	if name == "" {
		http.Error(w, "name is required", http.StatusBadRequest)
		return
	}

	// Rate limit by IP before upgrading.
	ip, _, _ := net.SplitHostPort(r.RemoteAddr)
	if ip == "" {
		ip = r.RemoteAddr
	}
	if !h.limiter.check(ip) {
		http.Error(w, "too many auth failures", http.StatusTooManyRequests)
		return
	}

	upgrader := websocket.Upgrader{
		ReadBufferSize:  1024,
		WriteBufferSize: 1024,
		// Allow all origins for MVP. Tighten in production.
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("websocket upgrade: %v", err)
		return
	}

	// Read the first message as auth. The client must send
	// {"type": "auth", "content": "<password>"} before anything else.
	conn.SetReadDeadline(time.Now().Add(authTimeout))
	_, data, err := conn.ReadMessage()
	if err != nil {
		conn.Close()
		return
	}

	var authMsg protocol.Message
	if err := json.Unmarshal(data, &authMsg); err != nil || authMsg.Type != protocol.TypeAuth {
		sendError(conn, "expected auth message")
		conn.Close()
		return
	}

	if !h.session.CheckPassword(authMsg.Content) {
		h.limiter.record(ip)
		sendError(conn, "wrong password")
		conn.Close()
		return
	}

	// Auth succeeded — register the client.
	client := &Client{
		hub:  h,
		conn: conn,
		send: make(chan []byte, sendBufSize),
		name: name,
	}

	h.register <- client

	go client.writePump()
	go client.readPump()
}

// sendError writes a system error message to a WebSocket connection.
func sendError(conn *websocket.Conn, msg string) {
	errMsg := protocol.NewSystem(msg)
	data, err := errMsg.Encode()
	if err != nil {
		return
	}
	conn.SetWriteDeadline(time.Now().Add(writeWait))
	// Best-effort — connection may already be closing.
	_ = conn.WriteMessage(websocket.TextMessage, data)
}

// ClientCount returns the number of connected clients.
func (h *Hub) ClientCount() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.clients)
}

// ClientNames returns the names of all connected clients.
func (h *Hub) ClientNames() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	names := make([]string, 0, len(h.clients))
	for c := range h.clients {
		names = append(names, c.name)
	}
	return names
}

// Client represents a single WebSocket connection.
type Client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan []byte
	name string
}

// readPump reads messages from the WebSocket and routes them.
func (c *Client) readPump() {
	defer func() {
		c.hub.unregister <- c
		c.conn.Close()
	}()

	c.conn.SetReadLimit(maxMessageSize)
	c.conn.SetReadDeadline(time.Now().Add(pongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure, websocket.CloseAbnormalClosure) {
				log.Printf("websocket read: %v", err)
			}
			break
		}

		var msg protocol.Message
		if err := json.Unmarshal(data, &msg); err != nil {
			log.Printf("decode client message: %v", err)
			continue
		}

		// Stamp the user name from the authenticated client.
		msg.User = c.name
		if msg.Timestamp == 0 {
			msg.Timestamp = time.Now().UnixMilli()
		}

		switch msg.Type {
		case protocol.TypePrompt:
			// Route prompts to the handler (relay), then broadcast so
			// everyone sees the prompt was sent.
			if c.hub.onPrompt != nil {
				c.hub.onPrompt(msg)
			}
			c.hub.BroadcastMessage(msg)

		case protocol.TypeAbort:
			// Route abort to the handler (relay), then broadcast so
			// everyone sees who requested the abort.
			if c.hub.onAbort != nil {
				c.hub.onAbort(msg)
			}
			sysMsg := protocol.NewSystem(fmt.Sprintf("%s aborted the agent", msg.User))
			c.hub.BroadcastMessage(sysMsg)

		case protocol.TypeWho:
			// Respond with a participant list. Sent to the requesting client
			// only via broadcast (everyone sees it — harmless and simpler).
			names := c.hub.ClientNames()
			content := fmt.Sprintf("participants (%d): %s", len(names), strings.Join(names, ", "))
			c.hub.BroadcastMessage(protocol.NewSystem(content))

		case protocol.TypeChat:
			if c.hub.onChat != nil {
				c.hub.onChat(msg)
			}
			c.hub.BroadcastMessage(msg)

		default:
			// Ignore unknown types from clients.
		}
	}
}

// writePump sends messages from the send channel to the WebSocket.
func (c *Client) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
	}()

	for {
		select {
		case message, ok := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				c.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}

			// One message per frame — batching breaks JSON parsing on the receiver.
			if err := c.conn.WriteMessage(websocket.TextMessage, message); err != nil {
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}
