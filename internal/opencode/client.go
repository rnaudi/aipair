// client.go — HTTP client for the opencode serve API.
//
// opencode's headless mode ("opencode serve") exposes a REST API for session
// management, prompt submission, and permission replies. This client wraps
// those endpoints with typed Go methods.
//
// The SSE event stream (GET /event) is handled separately in sse.go.
package opencode

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

// Client talks to an opencode serve instance over HTTP.
type Client struct {
	baseURL    string
	httpClient *http.Client
}

// NewClient creates a client pointing at the given opencode serve base URL
// (e.g. "http://127.0.0.1:4096").
func NewClient(baseURL string) *Client {
	return &Client{
		baseURL:    baseURL,
		httpClient: &http.Client{},
	}
}

// sessionRequest is the body for POST /session.
type sessionRequest struct {
	Permissions []permission `json:"permission"`
}

type permission struct {
	Permission string `json:"permission"`
	Pattern    string `json:"pattern"`
	Action     string `json:"action"`
}

// sessionResponse is the response from POST /session.
type sessionResponse struct {
	ID string `json:"id"`
}

// CreateSession creates a new opencode session with auto-approve permissions
// for all tools. Returns the session ID.
func (c *Client) CreateSession(ctx context.Context) (string, error) {
	body := sessionRequest{
		Permissions: []permission{
			{Permission: "*", Pattern: "*", Action: "allow"},
		},
	}

	data, err := json.Marshal(body)
	if err != nil {
		return "", fmt.Errorf("marshal session request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/session", bytes.NewReader(data))
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("post /session: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("post /session: status %d: %s", resp.StatusCode, respBody)
	}

	var result sessionResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("decode session response: %w", err)
	}

	if result.ID == "" {
		return "", fmt.Errorf("post /session: empty session ID in response")
	}

	return result.ID, nil
}

// promptRequest is the body for POST /session/:id/prompt_async.
type promptRequest struct {
	Parts []promptPart `json:"parts"`
}

type promptPart struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

// SendPrompt sends a text prompt to the given session asynchronously.
// Returns immediately after the server acknowledges the request (204).
func (c *Client) SendPrompt(ctx context.Context, sessionID string, text string) error {
	body := promptRequest{
		Parts: []promptPart{
			{Type: "text", Text: text},
		},
	}

	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal prompt: %w", err)
	}

	url := fmt.Sprintf("%s/session/%s/prompt_async", c.baseURL, sessionID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("post prompt_async: %w", err)
	}
	defer resp.Body.Close()

	// opencode returns 204 No Content on success.
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("post prompt_async: status %d: %s", resp.StatusCode, respBody)
	}

	return nil
}

// Abort cancels any active processing in the given session.
func (c *Client) Abort(ctx context.Context, sessionID string) error {
	url := fmt.Sprintf("%s/session/%s/abort", c.baseURL, sessionID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("post abort: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("post abort: status %d: %s", resp.StatusCode, respBody)
	}

	return nil
}

// permissionReply is the body for POST /permission/:id/reply.
type permissionReply struct {
	Reply string `json:"reply"`
}

// ReplyPermission responds to a permission request from opencode.
// Common replies: "always", "once", "never".
func (c *Client) ReplyPermission(ctx context.Context, requestID string, reply string) error {
	body := permissionReply{Reply: reply}

	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal permission reply: %w", err)
	}

	url := fmt.Sprintf("%s/permission/%s/reply", c.baseURL, requestID)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("post permission reply: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("post permission reply: status %d: %s", resp.StatusCode, respBody)
	}

	return nil
}
