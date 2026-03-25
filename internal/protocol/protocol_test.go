// protocol_test.go — Tests for message constructors and encode/decode.
package protocol

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestEncodeDecodeChatRoundTrip(t *testing.T) {
	t.Parallel()

	original := NewChat("alice", "hello team")
	data, err := original.Encode()
	assert.NoError(t, err)

	decoded, err := Decode(data)
	assert.NoError(t, err)

	assert.Equal(t, original, decoded)
}

func TestEncodeDecodeLLMCallRoundTrip(t *testing.T) {
	t.Parallel()

	original := NewLLMCall(LLMCall{
		Sequence:     3,
		Model:        "claude-3-opus",
		InputTokens:  500,
		OutputTokens: 200,
		DurationMs:   3400,
		FinishReason: "end_turn",
		Provider:     "anthropic",
	})

	data, err := original.Encode()
	assert.NoError(t, err)

	decoded, err := Decode(data)
	assert.NoError(t, err)

	assert.Equal(t, original, decoded)
}

func TestDecodeInvalidJSON(t *testing.T) {
	t.Parallel()

	_, err := Decode([]byte("not json"))
	assert.Error(t, err)
}

func TestEncodeOmitsEmptyFields(t *testing.T) {
	t.Parallel()

	// Agent output has no user and no call — those fields should be omitted.
	msg := NewAgentOutput("line")
	data, err := msg.Encode()
	assert.NoError(t, err)

	// Parse as raw JSON to inspect keys.
	var raw map[string]json.RawMessage
	assert.NoError(t, json.Unmarshal(data, &raw))

	_, hasUser := raw["user"]
	assert.False(t, hasUser, "empty user field should be omitted")

	_, hasCall := raw["call"]
	assert.False(t, hasCall, "nil call field should be omitted")

	_, hasContent := raw["content"]
	assert.True(t, hasContent, "content should be present")
}

func TestNewAbortRoundTrip(t *testing.T) {
	t.Parallel()

	original := NewAbort("bob")
	data, err := original.Encode()
	assert.NoError(t, err)

	decoded, err := Decode(data)
	assert.NoError(t, err)

	assert.Equal(t, original, decoded)
}

func TestWhoTypeConstant(t *testing.T) {
	t.Parallel()

	// TypeWho is a signal message — no constructor needed, but the
	// constant should be usable in a Message literal.
	msg := Message{Type: TypeWho, User: "charlie"}
	data, err := msg.Encode()
	assert.NoError(t, err)

	decoded, err := Decode(data)
	assert.NoError(t, err)

	assert.Equal(t, TypeWho, decoded.Type)
	assert.Equal(t, "charlie", decoded.User)
}
