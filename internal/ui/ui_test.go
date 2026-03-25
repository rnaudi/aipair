// ui_test.go — Tests for terminal formatting and color assignment.
package ui

import (
	"strings"
	"testing"

	"github.com/rnaudi/aipair/internal/protocol"

	"github.com/stretchr/testify/assert"
)

func TestUserColorDeterministic(t *testing.T) {
	t.Parallel()

	// Same name must always produce the same color.
	c1 := UserColor("alice")
	c2 := UserColor("alice")
	assert.Equal(t, c1, c2)

	// Across many calls, still stable.
	for range 100 {
		assert.Equal(t, c1, UserColor("alice"))
	}
}

func TestUserColorDistribution(t *testing.T) {
	t.Parallel()

	// A handful of common names should not all map to the same color.
	names := []string{"alice", "bob", "charlie", "dave", "eve", "frank"}
	seen := make(map[string]bool)
	for _, name := range names {
		seen[UserColor(name)] = true
	}

	// With 6 names and 6 colors, we expect at least 3 distinct colors
	// (pigeonhole + hash distribution). Exact count depends on hash.
	assert.GreaterOrEqual(t, len(seen), 3, "expected at least 3 distinct colors from 6 names")
}

func TestChatWithColors(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(true)
	msg := protocol.NewChat("alice", "hello team")
	out := f.Chat(msg)

	assert.Contains(t, out, "alice")
	assert.Contains(t, out, "hello team")
	assert.Contains(t, out, "\033[") // Contains ANSI escapes
	assert.True(t, strings.HasSuffix(out, "\n"))
}

func TestPromptWithColors(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(true)
	msg := protocol.NewPrompt("bob", "fix the bug")
	out := f.Prompt(msg)

	assert.Contains(t, out, "bob")
	assert.Contains(t, out, ">")
	assert.Contains(t, out, "fix the bug")
	assert.Contains(t, out, "\033[") // Contains ANSI escapes
}

func TestSystemWithColors(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(true)
	msg := protocol.NewSystem("alice joined")
	out := f.System(msg)

	assert.Contains(t, out, "*")
	assert.Contains(t, out, "alice joined")
	assert.Contains(t, out, "\033[") // Contains ANSI escapes
}

func TestLLMCallWithColors(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(true)
	call := &protocol.LLMCall{
		Sequence:     1,
		Model:        "claude-sonnet-4-20250514",
		InputTokens:  1200,
		OutputTokens: 850,
		DurationMs:   3200,
		ToolCalls:    []string{"edit_file", "bash"},
	}
	out := f.LLMCall(call)

	assert.Contains(t, out, "#1")
	assert.Contains(t, out, "claude-sonnet-4-20250514")
	assert.Contains(t, out, "1200 in")
	assert.Contains(t, out, "850 out")
	assert.Contains(t, out, "3200ms")
	assert.Contains(t, out, "tools: edit_file, bash")
	assert.Contains(t, out, "\033[") // Contains ANSI escapes
}

func TestLLMCallNoTools(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(true)
	call := &protocol.LLMCall{
		Sequence:     2,
		Model:        "gpt-4o",
		InputTokens:  500,
		OutputTokens: 200,
		DurationMs:   1100,
	}
	out := f.LLMCall(call)

	assert.Contains(t, out, "#2")
	assert.Contains(t, out, "gpt-4o")
	assert.NotContains(t, out, "tools:")
}

func TestNoColorChat(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(false)
	msg := protocol.NewChat("alice", "hello")
	out := f.Chat(msg)

	assert.NotContains(t, out, "\033[", "NO_COLOR mode should produce no ANSI escapes")
	assert.Contains(t, out, "alice")
	assert.Contains(t, out, "hello")
}

func TestNoColorPrompt(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(false)
	msg := protocol.NewPrompt("bob", "deploy")
	out := f.Prompt(msg)

	assert.NotContains(t, out, "\033[")
	assert.Contains(t, out, "bob")
	assert.Contains(t, out, ">")
	assert.Contains(t, out, "deploy")
}

func TestNoColorBanner(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(false)
	out := f.Banner("dev", 12345, "127.0.0.1:8080", "blue-happy-fox", "secret123", "127.0.0.1:9000")

	assert.NotContains(t, out, "\033[")
	assert.Contains(t, out, "aipair")
	assert.Contains(t, out, "blue-happy-fox")
	assert.Contains(t, out, "secret123")
	assert.Contains(t, out, "12345")
}

func TestBannerContainsAllFields(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(true)
	out := f.Banner("v0.1.0", 9999, "127.0.0.1:8080", "red-fast-cat", "hunter2", "127.0.0.1:4567")

	assert.Contains(t, out, "v0.1.0")
	assert.Contains(t, out, "9999")
	assert.Contains(t, out, "127.0.0.1:8080")
	assert.Contains(t, out, "red-fast-cat")
	assert.Contains(t, out, "hunter2")
	assert.Contains(t, out, "ws://127.0.0.1:4567/ws")
	assert.Contains(t, out, "aipair join 127.0.0.1:4567 red-fast-cat")
}

func TestToolCallDim(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(true)
	out := f.ToolCall("[tool] edit_file: running")
	assert.Contains(t, out, "[tool] edit_file: running")
	assert.Contains(t, out, "\033[2m") // dim
}

func TestAgentOutputPassthrough(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(true)
	out := f.AgentOutput("some agent text")
	assert.Equal(t, "some agent text", out)
}

func TestConnected(t *testing.T) {
	t.Parallel()

	f := NewFormatterWithColors(true)
	out := f.Connected("blue-happy-fox")
	assert.Contains(t, out, "blue-happy-fox")
	assert.Contains(t, out, "Connected")
}
