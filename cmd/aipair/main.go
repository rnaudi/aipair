// main.go — CLI entry point for aipair.
//
// Two subcommands:
//   - start: spawn opencode serve, start proxy + hub + relay, print session info
//   - join:  connect to an existing session as a WebSocket client
//
// The host (start) also acts as a participant — their terminal becomes a
// chat/prompt interface just like a join client.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rnaudi/aipair/internal/agent"
	"github.com/rnaudi/aipair/internal/capture"
	"github.com/rnaudi/aipair/internal/cert"
	"github.com/rnaudi/aipair/internal/hub"
	"github.com/rnaudi/aipair/internal/netutil"
	"github.com/rnaudi/aipair/internal/opencode"
	"github.com/rnaudi/aipair/internal/protocol"
	"github.com/rnaudi/aipair/internal/relay"
	"github.com/rnaudi/aipair/internal/session"
	"github.com/rnaudi/aipair/internal/ui"

	"github.com/gorilla/websocket"
	"github.com/sirupsen/logrus"
)

const usage = `Usage:
    aipair start [flags]
    aipair join <host:port> <session-slug>
    aipair --version
    aipair --help

Flags (start):
    --port <port>    WebSocket server port (default: random)
    --name <name>    Your display name (default: $USER)

Flags (join):
    --name <name>    Your display name (default: $USER)

Examples:
    aipair start
    aipair start --port 8432
    aipair join localhost:8432 blue-happy-fox`

// Version can be set at link time.
var Version string

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintf(os.Stderr, "%s\n", usage)
		os.Exit(1)
	}

	switch os.Args[1] {
	case "start":
		startCmd(os.Args[2:])
	case "join":
		joinCmd(os.Args[2:])
	case "--version", "-version":
		fmt.Println(version())
	case "--help", "-help", "-h":
		fmt.Fprintf(os.Stderr, "%s\n", usage)
	default:
		fmt.Fprintf(os.Stderr, "%s\n", usage)
		os.Exit(1)
	}
}

func version() string {
	if Version != "" {
		return Version
	}
	return "dev"
}

func defaultName() string {
	if name := os.Getenv("USER"); name != "" {
		return name
	}
	return "anon"
}

// startCmd implements the "start" subcommand: spawn opencode, proxy, hub, relay.
func startCmd(args []string) {
	flags := flag.NewFlagSet("start", flag.ContinueOnError)
	flags.Usage = func() { fmt.Fprintf(os.Stderr, "%s\n", usage) }

	port := flags.String("port", "0", "WebSocket server port (0 = random)")
	name := flags.String("name", defaultName(), "your display name")

	if err := flags.Parse(args); err != nil {
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sess := session.NewSession()

	// Suppress go-mitmproxy's internal logrus output — it logs ERRO on
	// cancelled requests (e.g. during abort) which is expected and noisy.
	// Our own code already handles proxy errors via ProxyOptions.OnCall
	// and the proxyErrCh channel.
	logrus.SetLevel(logrus.FatalLevel)

	var h *hub.Hub // forward-declared so OnCall closure can reference it
	p, err := capture.NewProxy(capture.ProxyOptions{
		OnCall: func(call capture.CapturedCall) {
			if h == nil || !call.IsLLM {
				return
			}
			msg := protocol.NewLLMCall(protocol.LLMCall{
				Sequence:     call.Sequence,
				Model:        call.EffectiveModel(),
				InputTokens:  call.InputTokens,
				OutputTokens: call.OutputTokens,
				DurationMs:   call.Duration.Milliseconds(),
				ToolCalls:    call.ToolCalls,
				FinishReason: call.FinishReason,
				Provider:     call.Provider,
			})
			h.BroadcastMessage(msg)
		},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "[aipair] create proxy: %v\n", err)
		os.Exit(1)
	}

	proxyErrCh := make(chan error, 1)
	go func() {
		proxyErrCh <- p.Start()
	}()

	waitCtx, waitCancel := context.WithTimeout(ctx, 2*time.Second)
	defer waitCancel()
	if err := capture.WaitForProxy(waitCtx, p.Addr()); err != nil {
		fmt.Fprintf(os.Stderr, "[aipair] proxy not ready: %v\n", err)
		os.Exit(1)
	}

	select {
	case err := <-proxyErrCh:
		fmt.Fprintf(os.Stderr, "[aipair] start proxy: %v\n", err)
		os.Exit(1)
	default:
	}

	// 3. Generate combined CA PEM for the opencode process.
	caCert := p.Inner().GetCertificate()
	tmpDir, err := os.MkdirTemp("", "aipair-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "[aipair] create temp dir: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	pemPath, err := cert.WriteCombinedPEM(&caCert, tmpDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[aipair] write combined PEM: %v\n", err)
		os.Exit(1)
	}

	proxyURL := "http://" + p.Addr()
	sa, err := agent.StartServer(ctx, agent.ServerOptions{
		Command:     "opencode",
		Args:        []string{"serve", "--port", "0"},
		ReadyPrefix: "opencode server listening on ",
		Timeout:     15 * time.Second,
		Env: []string{
			"HTTP_PROXY=" + proxyURL,
			"HTTPS_PROXY=" + proxyURL,
			"http_proxy=" + proxyURL,
			"https_proxy=" + proxyURL,
			"SSL_CERT_FILE=" + pemPath,
			"NODE_EXTRA_CA_CERTS=" + pemPath,
			"REQUESTS_CA_BUNDLE=" + pemPath,
			"DENO_CERT=" + pemPath,
		},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "[aipair] start opencode: %v\n", err)
		os.Exit(1)
	}

	oc := opencode.NewClient(sa.URL)
	sessionID, err := oc.CreateSession(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[aipair] create opencode session: %v\n", err)
		os.Exit(1)
	}

	// All handler closures capture `r` by pointer — they're only invoked
	// after clients connect, by which time r is assigned.
	var r *relay.Relay
	h = hub.NewHub(sess,
		func(msg protocol.Message) {
			if r != nil {
				r.SendPrompt(msg)
			}
		},
		func(msg protocol.Message) {
			if r != nil {
				r.Abort(ctx)
			}
		},
		func(msg protocol.Message) {
			if r != nil {
				r.RecordChat(msg)
			}
		},
	)
	go h.Run()

	r = relay.NewRelay(h, oc, sessionID)

	// Start relay in background.
	relayCtx, relayCancel := context.WithCancel(ctx)
	defer relayCancel()
	go r.Run(relayCtx)

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.HandleWebSocket)

	ln, err := net.Listen("tcp", "0.0.0.0:"+*port)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[aipair] listen: %v\n", err)
		os.Exit(1)
	}

	server := &http.Server{Handler: mux}
	go func() {
		if err := server.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("[aipair] http serve: %v", err)
		}
	}()

	// The listener is on 0.0.0.0, so its Addr() reports "0.0.0.0:PORT".
	// Extract the port and build two addresses:
	//   - lanAddr: LAN IP + port, for the banner / share command
	//   - localAddr: 127.0.0.1 + port, for the host's own WS connection
	_, listenPort, _ := net.SplitHostPort(ln.Addr().String())
	lanAddr := net.JoinHostPort(netutil.LANIP(), listenPort)
	localAddr := net.JoinHostPort("127.0.0.1", listenPort)

	f := ui.NewFormatter()
	fmt.Fprint(os.Stderr, f.Banner(version(), sa.PID(), p.Addr(), sess.Slug, sess.Password, lanAddr))

	// Connect host as first participant.
	wsURL := fmt.Sprintf("ws://%s/ws?room=%s&name=%s",
		localAddr, sess.Slug, url.QueryEscape(*name))

	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "[aipair] host connect: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	// Send auth handshake as first message.
	if err := sendAuth(conn, sess.Password); err != nil {
		fmt.Fprintf(os.Stderr, "[aipair] host auth: %v\n", err)
		os.Exit(1)
	}

	// Read pump: display messages from hub.
	go readPump(conn, f)

	// Handle SIGINT/SIGTERM for clean shutdown.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Input pump: read lines from stdin, route to chat or prompt.
	inputDone := make(chan struct{})
	go func() {
		defer close(inputDone)
		stdinPump(conn, *name)
	}()

	// Wait for agent exit or signal.
	agentDone := make(chan struct{})
	go func() {
		sa.Wait()
		close(agentDone)
	}()

	select {
	case <-agentDone:
		fmt.Fprintf(os.Stderr, "\n[aipair] opencode exited\n")
	case <-sigCh:
		fmt.Fprintf(os.Stderr, "\n[aipair] shutting down...\n")
	case <-inputDone:
		fmt.Fprintf(os.Stderr, "\n[aipair] stdin closed\n")
	}

	// Cleanup: broadcast session end to all participants, then tear down.
	h.BroadcastMessage(protocol.NewSessionEnd())
	relayCancel()
	cancel()
	conn.Close()
	h.Stop()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("[aipair] http shutdown: %v", err)
	}
	if err := p.Stop(); err != nil {
		log.Printf("[aipair] proxy stop: %v", err)
	}
	p.Wait()
}

// joinCmd implements the "join" subcommand: connect to an existing session.
// Auto-reconnects with exponential backoff when the WebSocket drops.
func joinCmd(args []string) {
	flags := flag.NewFlagSet("join", flag.ContinueOnError)
	flags.Usage = func() { fmt.Fprintf(os.Stderr, "%s\n", usage) }

	name := flags.String("name", defaultName(), "your display name")

	if err := flags.Parse(args); err != nil {
		os.Exit(1)
	}

	posArgs := flags.Args()
	if len(posArgs) < 2 {
		fmt.Fprintf(os.Stderr, "Usage: aipair join <host:port> <session-slug>\n")
		os.Exit(1)
	}

	hostPort := posArgs[0]
	slug := posArgs[1]

	// Prompt for password.
	fmt.Fprintf(os.Stderr, "Password: ")
	scanner := bufio.NewScanner(os.Stdin)
	if !scanner.Scan() {
		fmt.Fprintf(os.Stderr, "no password provided\n")
		os.Exit(1)
	}
	password := strings.TrimSpace(scanner.Text())

	wsURL := fmt.Sprintf("ws://%s/ws?room=%s&name=%s",
		hostPort, slug, url.QueryEscape(*name))

	f := ui.NewFormatter()

	// connWriter serializes WebSocket writes from the stdinPump across
	// reconnections. The stdinPump always writes to the current connection.
	cw := &connWriter{}

	// Handle SIGINT/SIGTERM. A dedicated goroutine watches for signals and
	// closes the active connection, which unblocks readPump and lets the
	// reconnection loop exit cleanly.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigCh
		cw.close()
	}()

	// Input pump: read lines from stdin. Writes go through connWriter
	// so reconnection can swap the underlying connection.
	inputDone := make(chan struct{})
	go func() {
		defer close(inputDone)
		stdinPumpWriter(cw, scanner, *name)
	}()

	// Reconnection loop with exponential backoff.
	const (
		initialBackoff = 1 * time.Second
		maxBackoff     = 30 * time.Second
	)
	backoff := initialBackoff
	firstConnect := true

	for {
		if cw.isClosed() {
			return
		}

		conn, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
		if err != nil {
			if firstConnect {
				if resp != nil && resp.StatusCode == http.StatusNotFound {
					fmt.Fprintf(os.Stderr, "session not found\n")
				} else if resp != nil && resp.StatusCode == http.StatusTooManyRequests {
					fmt.Fprintf(os.Stderr, "too many auth failures, try again later\n")
				} else {
					fmt.Fprintf(os.Stderr, "connect: %v\n", err)
				}
				os.Exit(1)
			}
			// Reconnect attempt failed — back off and retry.
			fmt.Fprintf(os.Stderr, "\n%s", f.System(protocol.NewSystem(
				fmt.Sprintf("reconnecting in %s...", backoff))))
			select {
			case <-time.After(backoff):
			case <-inputDone:
				return
			}
			if cw.isClosed() {
				return
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}

		// Send auth handshake.
		if err := sendAuth(conn, password); err != nil {
			conn.Close()
			if firstConnect {
				fmt.Fprintf(os.Stderr, "auth: %v\n", err)
				os.Exit(1)
			}
			continue
		}

		if firstConnect {
			fmt.Fprint(os.Stderr, f.Connected(slug))
			firstConnect = false
		} else {
			fmt.Fprint(os.Stderr, f.System(protocol.NewSystem("reconnected")))
		}

		// Reset backoff on successful connection.
		backoff = initialBackoff

		// Set the connection for the stdinPump to write to.
		cw.set(conn)

		// readPump blocks until the connection drops or session ends.
		sessionEnded := readPump(conn, f)

		// Connection dropped — clean up and attempt reconnect.
		conn.Close()
		cw.set(nil)

		if sessionEnded || cw.isClosed() {
			return
		}

		fmt.Fprint(os.Stderr, f.System(protocol.NewSystem("connection lost")))

		select {
		case <-inputDone:
			return
		default:
		}
	}
}

// connWriter serializes WebSocket writes across reconnections.
// The stdinPump writes through this so reconnection can swap the connection.
// Also supports close() to force-disconnect on shutdown (e.g. Ctrl+C).
type connWriter struct {
	mu     sync.Mutex
	conn   *websocket.Conn
	closed bool
}

func (w *connWriter) set(conn *websocket.Conn) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.conn = conn
}

func (w *connWriter) write(data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.conn == nil {
		return fmt.Errorf("not connected")
	}
	return w.conn.WriteMessage(websocket.TextMessage, data)
}

// close shuts down the active connection and marks the writer as permanently
// closed. This unblocks readPump (which is stuck in conn.ReadMessage) so the
// join reconnection loop can check the shutdown flag and exit.
func (w *connWriter) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	if w.conn != nil {
		w.conn.Close()
	}
}

func (w *connWriter) isClosed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closed
}

// routeInput maps a terminal input line to a protocol message.
// Returns false for lines handled locally (e.g. /help) or empty lines.
func routeInput(name, line string) (protocol.Message, bool) {
	if line == "" {
		return protocol.Message{}, false
	}
	switch {
	case line == "!abort":
		return protocol.NewAbort(name), true
	case line == "/who":
		return protocol.Message{
			Type:      protocol.TypeWho,
			User:      name,
			Timestamp: time.Now().UnixMilli(),
		}, true
	case line == "/help":
		fmt.Fprint(os.Stderr, helpText)
		return protocol.Message{}, false
	case strings.HasPrefix(line, "!"):
		return protocol.NewPrompt(name, strings.TrimPrefix(line, "!")), true
	default:
		return protocol.NewChat(name, line), true
	}
}

// stdinPumpWriter reads lines from os.Stdin and sends them via the connWriter.
// Uses an existing scanner (which already consumed the password line).
func stdinPumpWriter(cw *connWriter, scanner *bufio.Scanner, name string) {
	for scanner.Scan() {
		msg, ok := routeInput(name, scanner.Text())
		if !ok {
			continue
		}
		data, err := msg.Encode()
		if err != nil {
			log.Printf("[aipair] encode: %v", err)
			continue
		}
		if err := cw.write(data); err != nil {
			// Connection is nil or broken — stdinPump keeps running,
			// the reconnect loop will provide a new connection.
			continue
		}
	}
}

// readPump reads messages from the WebSocket and prints them to stderr.
// Returns true if a session_end message was received (caller should not
// reconnect), false on any other disconnect.
//
// Tracks whether the last agent output ended with a newline so we can
// insert a line break before non-agent messages. Without this, [llm]
// summaries and system lines run into the tail of agent prose.
func readPump(conn *websocket.Conn, f ui.Formatter) bool {
	agentDangling := false // true when last agent output didn't end with \n

	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) &&
				!errors.Is(err, net.ErrClosed) {
				log.Printf("[aipair] read: %v", err)
			}
			return false
		}

		var msg protocol.Message
		if err := json.Unmarshal(data, &msg); err != nil {
			continue
		}

		// If the previous agent output didn't end with a newline and this
		// message is anything other than more agent output, insert a line
		// break so the next line starts clean.
		if agentDangling && msg.Type != protocol.TypeAgentOutput {
			fmt.Fprint(os.Stderr, "\n")
			agentDangling = false
		}

		switch msg.Type {
		case protocol.TypeChat:
			fmt.Fprint(os.Stderr, f.Chat(msg))
		case protocol.TypePrompt:
			fmt.Fprint(os.Stderr, f.Prompt(msg))
		case protocol.TypeAgentOutput:
			fmt.Fprint(os.Stderr, f.AgentOutput(msg.Content))
			agentDangling = len(msg.Content) > 0 && !strings.HasSuffix(msg.Content, "\n")
		case protocol.TypeLLMCall:
			if msg.Call != nil {
				fmt.Fprint(os.Stderr, f.LLMCall(msg.Call))
			}
		case protocol.TypeSystem:
			fmt.Fprint(os.Stderr, f.System(msg))
		case protocol.TypeSessionEnd:
			fmt.Fprintf(os.Stderr, "\n[aipair] %s\n", msg.Content)
			return true
		}
	}
}

// sendAuth sends the auth handshake message over the WebSocket.
func sendAuth(conn *websocket.Conn, password string) error {
	authMsg := protocol.NewAuth(password)
	data, err := authMsg.Encode()
	if err != nil {
		return fmt.Errorf("encode auth: %w", err)
	}
	return conn.WriteMessage(websocket.TextMessage, data)
}

// helpText is printed locally when the user types /help.
const helpText = `Commands:
  !<prompt>   Send a prompt to the agent
  !abort      Cancel the agent's current task
  /who        List participants in the session
  /help       Show this help
  (anything else is sent as chat)
`

// stdinPump reads lines from os.Stdin and sends them over the WebSocket.
func stdinPump(conn *websocket.Conn, name string) {
	scanner := bufio.NewScanner(os.Stdin)
	for scanner.Scan() {
		msg, ok := routeInput(name, scanner.Text())
		if !ok {
			continue
		}
		data, err := msg.Encode()
		if err != nil {
			log.Printf("[aipair] encode: %v", err)
			continue
		}
		if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
			log.Printf("[aipair] write: %v", err)
			return
		}
	}
}
