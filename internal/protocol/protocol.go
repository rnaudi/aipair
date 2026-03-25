// protocol.go — Message types for the WebSocket wire format.
//
// All messages between clients and the hub are JSON-encoded Message structs.
// The Type field determines how the hub routes the message: chat messages
// are broadcast to all participants, prompt messages are routed to the
// agent's stdin, and server-originated messages (agent_output, llm_call,
// system) are broadcast to all participants.
package protocol

import (
	"encoding/json"
	"time"
)

// Message types.
const (
	TypeChat        = "chat"         // human-to-human, never touches agent
	TypePrompt      = "prompt"       // routed to agent stdin
	TypeAbort       = "abort"        // client requests agent abort
	TypeWho         = "who"          // client requests participant list
	TypeAgentOutput = "agent_output" // agent stdout/stderr broadcast
	TypeLLMCall     = "llm_call"     // captured LLM call metadata
	TypeSystem      = "system"       // join/leave/error notifications
	TypeAuth        = "auth"         // client→server password during handshake
	TypeSessionEnd  = "session_end"  // host signals session is ending
)

// Message is the wire format for all WebSocket communication.
type Message struct {
	Type      string   `json:"type"`
	User      string   `json:"user,omitempty"`
	Content   string   `json:"content,omitempty"`
	Timestamp int64    `json:"timestamp"`
	Call      *LLMCall `json:"call,omitempty"`
}

// LLMCall carries metadata about a captured LLM API call.
type LLMCall struct {
	Sequence     int      `json:"sequence"`
	Model        string   `json:"model,omitempty"`
	InputTokens  int64    `json:"input_tokens,omitempty"`
	OutputTokens int64    `json:"output_tokens,omitempty"`
	DurationMs   int64    `json:"duration_ms"`
	ToolCalls    []string `json:"tool_calls,omitempty"`
	FinishReason string   `json:"finish_reason,omitempty"`
	Provider     string   `json:"provider,omitempty"`
}

// NewChat creates a chat message.
func NewChat(user, content string) Message {
	return Message{
		Type:      TypeChat,
		User:      user,
		Content:   content,
		Timestamp: time.Now().UnixMilli(),
	}
}

// NewPrompt creates a prompt message (routed to agent stdin).
func NewPrompt(user, content string) Message {
	return Message{
		Type:      TypePrompt,
		User:      user,
		Content:   content,
		Timestamp: time.Now().UnixMilli(),
	}
}

// NewAgentOutput creates an agent output message.
func NewAgentOutput(content string) Message {
	return Message{
		Type:      TypeAgentOutput,
		Content:   content,
		Timestamp: time.Now().UnixMilli(),
	}
}

// NewLLMCall creates an LLM call metadata message.
func NewLLMCall(call LLMCall) Message {
	return Message{
		Type:      TypeLLMCall,
		Timestamp: time.Now().UnixMilli(),
		Call:      &call,
	}
}

// NewSystem creates a system notification message.
func NewSystem(content string) Message {
	return Message{
		Type:      TypeSystem,
		Content:   content,
		Timestamp: time.Now().UnixMilli(),
	}
}

// NewAbort creates an abort message (client requests agent cancellation).
func NewAbort(user string) Message {
	return Message{
		Type:      TypeAbort,
		User:      user,
		Timestamp: time.Now().UnixMilli(),
	}
}

// NewAuth creates an auth handshake message carrying the session password.
func NewAuth(password string) Message {
	return Message{
		Type:      TypeAuth,
		Content:   password,
		Timestamp: time.Now().UnixMilli(),
	}
}

// NewSessionEnd creates a session-end message broadcast by the host on shutdown.
func NewSessionEnd() Message {
	return Message{
		Type:      TypeSessionEnd,
		Content:   "session ended by host",
		Timestamp: time.Now().UnixMilli(),
	}
}

// Encode serializes a message to JSON bytes.
func (m Message) Encode() ([]byte, error) {
	return json.Marshal(m)
}

// Decode deserializes JSON bytes into a Message.
func Decode(data []byte) (Message, error) {
	var m Message
	err := json.Unmarshal(data, &m)
	return m, err
}
