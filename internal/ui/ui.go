// ui.go — Terminal formatting for chat messages, banners, and status lines.
//
// Design: All ANSI color and formatting logic is isolated here so the rest
// of the codebase deals only in plain protocol.Message values. The output
// targets stderr (the host/join terminal), not stdout.
//
// Color palette uses basic 16-color ANSI codes for maximum terminal
// compatibility. User names get a deterministic color based on FNV hash,
// so "alice" is always the same color regardless of join order or session.
//
// Respects the NO_COLOR convention (https://no-color.org/) and TERM=dumb.
package ui

import (
	"fmt"
	"hash/fnv"
	"os"
	"strings"
	"time"

	"github.com/rnaudi/aipair/internal/protocol"
)

// ANSI escape sequences for terminal formatting.
const (
	reset  = "\033[0m"
	bold   = "\033[1m"
	dim    = "\033[2m"
	italic = "\033[3m"

	// Foreground colors — basic 16-color palette for broad terminal support.
	fgRed     = "\033[31m"
	fgGreen   = "\033[32m"
	fgYellow  = "\033[33m"
	fgBlue    = "\033[34m"
	fgMagenta = "\033[35m"
	fgCyan    = "\033[36m"
)

// userColors is the rotation of colors assigned to usernames.
// Six distinct hues that are legible on both dark and light terminals.
var userColors = []string{fgCyan, fgGreen, fgYellow, fgMagenta, fgBlue, fgRed}

// Formatter handles all terminal output formatting. Carry one instance
// through the program — create with NewFormatter() for production or
// NewFormatterWithColors(bool) for tests.
type Formatter struct {
	colors bool
}

// NewFormatter creates a Formatter that auto-detects color support.
// Respects NO_COLOR (https://no-color.org/) and TERM=dumb.
func NewFormatter() Formatter {
	return Formatter{colors: detectColors()}
}

// NewFormatterWithColors creates a Formatter with explicit color control.
// Intended for tests.
func NewFormatterWithColors(enabled bool) Formatter {
	return Formatter{colors: enabled}
}

func detectColors() bool {
	if _, ok := os.LookupEnv("NO_COLOR"); ok {
		return false
	}
	if os.Getenv("TERM") == "dumb" {
		return false
	}
	return true
}

// ansi returns the escape sequence if colors are enabled, empty string otherwise.
func (f Formatter) ansi(code string) string {
	if !f.colors {
		return ""
	}
	return code
}

// UserColor returns the ANSI color code for a username, determined by
// FNV-1a hash. The same name always maps to the same color.
func UserColor(name string) string {
	h := fnv.New32a()
	h.Write([]byte(name))
	return userColors[h.Sum32()%uint32(len(userColors))]
}

// formatTimestamp renders a millisecond Unix timestamp as "HH:MM" in local time.
func formatTimestamp(ms int64) string {
	t := time.UnixMilli(ms)
	return t.Format("15:04")
}

// Chat formats a chat message: "14:32 alice: hello team"
// Timestamp is dim, username is colored, content is default.
func (f Formatter) Chat(msg protocol.Message) string {
	ts := formatTimestamp(msg.Timestamp)
	color := UserColor(msg.User)
	return fmt.Sprintf("%s%s%s %s%s%s: %s\n",
		f.ansi(dim), ts, f.ansi(reset),
		f.ansi(color), msg.User, f.ansi(reset),
		msg.Content,
	)
}

// Prompt formats a prompt message: "14:33 alice > fix the login bug"
// The ">" is bold yellow to signal this goes to the agent.
func (f Formatter) Prompt(msg protocol.Message) string {
	ts := formatTimestamp(msg.Timestamp)
	color := UserColor(msg.User)
	return fmt.Sprintf("%s%s%s %s%s%s %s>%s %s\n",
		f.ansi(dim), ts, f.ansi(reset),
		f.ansi(color), msg.User, f.ansi(reset),
		f.ansi(bold+fgYellow), f.ansi(reset),
		msg.Content,
	)
}

// AgentOutput formats agent text output. No prefix, no color —
// agent prose is the primary content and should breathe.
func (f Formatter) AgentOutput(content string) string {
	return content
}

// ToolCall formats a tool call status line in dim gray.
func (f Formatter) ToolCall(content string) string {
	return fmt.Sprintf("%s%s%s\n", f.ansi(dim), content, f.ansi(reset))
}

// LLMCall formats an LLM call summary in dim cyan.
func (f Formatter) LLMCall(call *protocol.LLMCall) string {
	tools := ""
	if len(call.ToolCalls) > 0 {
		tools = " | tools: " + strings.Join(call.ToolCalls, ", ")
	}

	return fmt.Sprintf("%s[llm] #%d %s | %d in / %d out | %dms%s%s\n",
		f.ansi(dim+fgCyan),
		call.Sequence,
		call.Model,
		call.InputTokens,
		call.OutputTokens,
		call.DurationMs,
		tools,
		f.ansi(reset),
	)
}

// System formats a system message (join/leave/error) in dim italic.
func (f Formatter) System(msg protocol.Message) string {
	ts := formatTimestamp(msg.Timestamp)
	return fmt.Sprintf("%s%s  * %s%s\n",
		f.ansi(dim+italic), ts, msg.Content, f.ansi(reset),
	)
}

// Banner formats the startup session info block.
// Key values (slug, password, join command) are highlighted.
func (f Formatter) Banner(version string, pid int, proxyAddr, slug, password, wsAddr string) string {
	var b strings.Builder

	b.WriteString(fmt.Sprintf("\n  %saipair%s %s\n",
		f.ansi(bold), f.ansi(reset), version))

	b.WriteString(fmt.Sprintf("  Agent:     opencode serve (pid %d)\n", pid))
	b.WriteString(fmt.Sprintf("  Proxy:     %s\n", proxyAddr))

	b.WriteString(fmt.Sprintf("  Session:   %s%s%s\n",
		f.ansi(bold+fgCyan), slug, f.ansi(reset)))

	b.WriteString(fmt.Sprintf("  Password:  %s%s%s\n",
		f.ansi(bold+fgYellow), password, f.ansi(reset)))

	b.WriteString(fmt.Sprintf("  Listening: ws://%s/ws\n", wsAddr))

	b.WriteString("\n  Share with your team:\n")
	b.WriteString(fmt.Sprintf("    %saipair join %s %s%s\n\n",
		f.ansi(bold), wsAddr, slug, f.ansi(reset)))

	return b.String()
}

// Connected formats the join-client connected banner.
func (f Formatter) Connected(slug string) string {
	return fmt.Sprintf("  Connected to %s%s%s\n\n",
		f.ansi(bold+fgCyan), slug, f.ansi(reset))
}
