// capture_test.go — Tests for proxy construction, host allowlist, and LLM parsing.
//
// The proxy's MITM behavior is difficult to unit test (requires real TLS
// connections through go-mitmproxy). These tests cover the parsing layer and
// the construction/configuration path.
package capture

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// --- Proxy construction and host allowlist ---

func TestNewProxyDefaults(t *testing.T) {
	t.Parallel()

	p, err := NewProxy(ProxyOptions{})
	assert.NoError(t, err)
	assert.NotEmpty(t, p.Addr())
	assert.True(t, p.isLLMHost("api.openai.com"))
	assert.True(t, p.isLLMHost("api.anthropic.com"))
	assert.True(t, p.isLLMHost("api.githubcopilot.com"))
	assert.False(t, p.isLLMHost("example.com"))
}

func TestNewProxyCustomHosts(t *testing.T) {
	t.Parallel()

	p, err := NewProxy(ProxyOptions{
		Hosts:     []string{"custom.api.com"},
		Wildcards: []string{".custom.com"},
	})
	assert.NoError(t, err)
	assert.True(t, p.isLLMHost("custom.api.com"))
	assert.True(t, p.isLLMHost("sub.custom.com"))
	assert.False(t, p.isLLMHost("api.openai.com"), "custom hosts should replace defaults")
}

func TestWildcardHostMatch(t *testing.T) {
	t.Parallel()

	p, err := NewProxy(ProxyOptions{
		Hosts:     []string{},
		Wildcards: []string{".githubcopilot.com"},
	})
	assert.NoError(t, err)
	assert.True(t, p.isLLMHost("models.githubcopilot.com"))
	assert.True(t, p.isLLMHost("a.b.githubcopilot.com"))
	assert.False(t, p.isLLMHost("githubcopilot.com"), "exact match requires dot prefix")
}

// --- InferProvider ---

func TestInferProviderOpenAI(t *testing.T) {
	t.Parallel()
	assert.Equal(t, ProviderOpenAI, InferProvider("api.openai.com"))
}

func TestInferProviderAnthropic(t *testing.T) {
	t.Parallel()
	assert.Equal(t, ProviderAnthropic, InferProvider("api.anthropic.com"))
}

func TestInferProviderGitHubCopilot(t *testing.T) {
	t.Parallel()
	assert.Equal(t, ProviderGitHubCopilot, InferProvider("api.githubcopilot.com"))
	assert.Equal(t, ProviderGitHubCopilot, InferProvider("copilot-proxy.githubusercontent.com"))
	assert.Equal(t, ProviderGitHubCopilot, InferProvider("models.githubcopilot.com"))
}

func TestInferProviderUnknown(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "", InferProvider("example.com"))
}

// --- ParseRequestModel ---

func TestParseRequestModel(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "gpt-4", ParseRequestModel([]byte(`{"model":"gpt-4","messages":[]}`)))
}

func TestParseRequestModelEmpty(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "", ParseRequestModel([]byte(`{}`)))
}

func TestParseRequestModelInvalidJSON(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "", ParseRequestModel([]byte(`not json`)))
}

// --- ParseOpenAIResponse ---

func TestParseOpenAIResponse(t *testing.T) {
	t.Parallel()

	body := []byte(`{
		"id": "chatcmpl-abc123",
		"model": "gpt-4o",
		"usage": {
			"prompt_tokens": 100,
			"completion_tokens": 50
		},
		"choices": [{
			"finish_reason": "stop",
			"message": {
				"tool_calls": [{
					"index": 0,
					"function": {"name": "read_file", "arguments": "{\"path\":\"main.go\"}"}
				}]
			}
		}]
	}`)

	pr := ParseOpenAIResponse(body)
	assert.Equal(t, "chatcmpl-abc123", pr.ID)
	assert.Equal(t, "gpt-4o", pr.Model)
	assert.Equal(t, int64(100), pr.InputTokens)
	assert.Equal(t, int64(50), pr.OutputTokens)
	assert.Equal(t, "stop", pr.FinishReason)
	assert.Equal(t, []string{"read_file"}, pr.ToolCalls)
	assert.Equal(t, []string{`{"path":"main.go"}`}, pr.ToolCallArgs)
}

func TestParseOpenAIResponseWithCache(t *testing.T) {
	t.Parallel()

	body := []byte(`{
		"id": "chatcmpl-cached",
		"model": "gpt-4o",
		"usage": {
			"prompt_tokens": 200,
			"completion_tokens": 30,
			"prompt_tokens_details": {"cached_tokens": 150}
		},
		"choices": [{"finish_reason": "stop", "message": {}}]
	}`)

	pr := ParseOpenAIResponse(body)
	assert.Equal(t, int64(150), pr.CacheReadTokens)
}

// --- ParseAnthropicResponse ---

func TestParseAnthropicResponse(t *testing.T) {
	t.Parallel()

	body := []byte(`{
		"id": "msg_abc123",
		"model": "claude-3-opus-20240229",
		"stop_reason": "end_turn",
		"usage": {
			"input_tokens": 200,
			"output_tokens": 75,
			"cache_read_input_tokens": 50,
			"cache_creation_input_tokens": 10
		},
		"content": [
			{"type": "text", "text": "Hello"},
			{"type": "tool_use", "name": "bash", "input": {"command": "ls"}}
		]
	}`)

	pr := ParseAnthropicResponse(body)
	assert.Equal(t, "msg_abc123", pr.ID)
	assert.Equal(t, "claude-3-opus-20240229", pr.Model)
	assert.Equal(t, "end_turn", pr.FinishReason)
	assert.Equal(t, int64(200), pr.InputTokens)
	assert.Equal(t, int64(75), pr.OutputTokens)
	assert.Equal(t, int64(50), pr.CacheReadTokens)
	assert.Equal(t, int64(10), pr.CacheWriteTokens)
	assert.Equal(t, []string{"bash"}, pr.ToolCalls)
}

// --- Error parsing ---

func TestParseOpenAIError(t *testing.T) {
	t.Parallel()

	body := []byte(`{"error":{"message":"Rate limit exceeded","type":"rate_limit_exceeded","code":"rate_limit"}}`)
	assert.Equal(t, "rate_limit_exceeded", ParseOpenAIError(body))
}

func TestParseOpenAIErrorFallbackToCode(t *testing.T) {
	t.Parallel()

	body := []byte(`{"error":{"message":"Some error","type":"","code":"insufficient_quota"}}`)
	assert.Equal(t, "insufficient_quota", ParseOpenAIError(body))
}

func TestParseAnthropicError(t *testing.T) {
	t.Parallel()

	body := []byte(`{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`)
	assert.Equal(t, "overloaded_error", ParseAnthropicError(body))
}

// --- SSE chunk parsing ---

func TestParseOpenAISSEChunkDone(t *testing.T) {
	t.Parallel()

	pr := ParseOpenAISSEChunk("[DONE]")
	assert.Empty(t, pr.ID)
	assert.Empty(t, pr.Model)
}

func TestParseOpenAISSEChunkWithUsage(t *testing.T) {
	t.Parallel()

	data := `{"id":"chatcmpl-x","model":"gpt-4o","usage":{"prompt_tokens":100,"completion_tokens":25},"choices":[{"finish_reason":"stop","delta":{}}]}`
	pr := ParseOpenAISSEChunk(data)
	assert.Equal(t, "chatcmpl-x", pr.ID)
	assert.Equal(t, int64(100), pr.InputTokens)
	assert.Equal(t, int64(25), pr.OutputTokens)
	assert.Equal(t, "stop", pr.FinishReason)
}

func TestParseAnthropicSSEChunkMessageStart(t *testing.T) {
	t.Parallel()

	data := `{"type":"message_start","message":{"id":"msg_123","model":"claude-3","usage":{"input_tokens":50,"output_tokens":0}}}`
	pr := ParseAnthropicSSEChunk("message_start", data)
	assert.Equal(t, "msg_123", pr.ID)
	assert.Equal(t, "claude-3", pr.Model)
	assert.Equal(t, int64(50), pr.InputTokens)
}

func TestParseAnthropicSSEChunkMessageDelta(t *testing.T) {
	t.Parallel()

	data := `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":42}}`
	pr := ParseAnthropicSSEChunk("message_delta", data)
	assert.Equal(t, "end_turn", pr.FinishReason)
	assert.Equal(t, int64(42), pr.OutputTokens)
}

// --- MergeSSEChunks ---

func TestMergeSSEChunksScalarFields(t *testing.T) {
	t.Parallel()

	chunks := []ParsedResponse{
		{ID: "abc", Model: "gpt-4"},
		{InputTokens: 100, OutputTokens: 50},
		{FinishReason: "stop"},
	}

	merged := MergeSSEChunks(chunks)
	assert.Equal(t, "abc", merged.ID)
	assert.Equal(t, "gpt-4", merged.Model)
	assert.Equal(t, int64(100), merged.InputTokens)
	assert.Equal(t, int64(50), merged.OutputTokens)
	assert.Equal(t, "stop", merged.FinishReason)
}

func TestMergeSSEChunksToolCallAccumulation(t *testing.T) {
	t.Parallel()

	// Simulate streaming tool call: name in first chunk, args across two chunks.
	chunks := []ParsedResponse{
		{
			rawToolCalls: []openaiToolCall{
				{Index: 0, Function: struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				}{Name: "read_file", Arguments: `{"pa`}},
			},
		},
		{
			rawToolCalls: []openaiToolCall{
				{Index: 0, Function: struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				}{Arguments: `th":"main.go"}`}},
			},
		},
	}

	merged := MergeSSEChunks(chunks)
	assert.Equal(t, []string{"read_file"}, merged.ToolCalls)
	assert.Equal(t, []string{`{"path":"main.go"}`}, merged.ToolCallArgs)
}

// --- CapturedCall.EffectiveModel ---

func TestEffectiveModelPrefersResponse(t *testing.T) {
	t.Parallel()

	c := CapturedCall{Model: "gpt-4o", RequestModel: "gpt-4"}
	assert.Equal(t, "gpt-4o", c.EffectiveModel())
}

func TestEffectiveModelFallsBackToRequest(t *testing.T) {
	t.Parallel()

	c := CapturedCall{RequestModel: "gpt-4"}
	assert.Equal(t, "gpt-4", c.EffectiveModel())
}
