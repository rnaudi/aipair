// client_test.go — Tests for the opencode HTTP client and SSE stream.
package opencode

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// checkCreateSession verifies CreateSession sends the correct request and
// parses the response.
func checkCreateSession(t *testing.T, statusCode int, responseBody string, wantID string, wantErr string) {
	t.Helper()

	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/session", r.URL.Path)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))

		buf := make([]byte, 4096)
		n, _ := r.Body.Read(buf)
		gotBody = buf[:n]

		w.WriteHeader(statusCode)
		fmt.Fprint(w, responseBody)
	}))
	defer srv.Close()

	c := NewClient(srv.URL)
	id, err := c.CreateSession(t.Context())

	if wantErr != "" {
		assert.Error(t, err)
		assert.Contains(t, err.Error(), wantErr)
		return
	}

	assert.NoError(t, err)
	assert.Equal(t, wantID, id)

	// Verify the request body has auto-approve permissions.
	var req sessionRequest
	assert.NoError(t, json.Unmarshal(gotBody, &req))
	assert.Len(t, req.Permissions, 1)
	assert.Equal(t, "*", req.Permissions[0].Permission)
	assert.Equal(t, "*", req.Permissions[0].Pattern)
	assert.Equal(t, "allow", req.Permissions[0].Action)
}

func TestCreateSession(t *testing.T) {
	t.Parallel()
	checkCreateSession(t, http.StatusOK, `{"id":"sess_abc123"}`, "sess_abc123", "")
}

func TestCreateSessionServerError(t *testing.T) {
	t.Parallel()
	checkCreateSession(t, http.StatusInternalServerError, "internal error", "", "status 500")
}

func TestCreateSessionEmptyID(t *testing.T) {
	t.Parallel()
	checkCreateSession(t, http.StatusOK, `{"id":""}`, "", "empty session ID")
}

// checkSendPrompt verifies SendPrompt sends the correct request.
func checkSendPrompt(t *testing.T, statusCode int, wantErr string) {
	t.Helper()

	var gotBody []byte
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		gotPath = r.URL.Path

		buf := make([]byte, 4096)
		n, _ := r.Body.Read(buf)
		gotBody = buf[:n]

		w.WriteHeader(statusCode)
	}))
	defer srv.Close()

	c := NewClient(srv.URL)
	err := c.SendPrompt(t.Context(), "sess_123", "fix the bug")

	if wantErr != "" {
		assert.Error(t, err)
		assert.Contains(t, err.Error(), wantErr)
		return
	}

	assert.NoError(t, err)
	assert.Equal(t, "/session/sess_123/prompt_async", gotPath)

	var req promptRequest
	assert.NoError(t, json.Unmarshal(gotBody, &req))
	assert.Len(t, req.Parts, 1)
	assert.Equal(t, "text", req.Parts[0].Type)
	assert.Equal(t, "fix the bug", req.Parts[0].Text)
}

func TestSendPrompt(t *testing.T) {
	t.Parallel()
	checkSendPrompt(t, http.StatusNoContent, "")
}

func TestSendPromptServerError(t *testing.T) {
	t.Parallel()
	checkSendPrompt(t, http.StatusInternalServerError, "status 500")
}

func TestAbort(t *testing.T) {
	t.Parallel()

	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	c := NewClient(srv.URL)
	err := c.Abort(t.Context(), "sess_456")

	assert.NoError(t, err)
	assert.Equal(t, "/session/sess_456/abort", gotPath)
}

func TestReplyPermission(t *testing.T) {
	t.Parallel()

	var gotBody []byte
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		gotPath = r.URL.Path

		buf := make([]byte, 4096)
		n, _ := r.Body.Read(buf)
		gotBody = buf[:n]

		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	c := NewClient(srv.URL)
	err := c.ReplyPermission(t.Context(), "perm_789", "always")

	assert.NoError(t, err)
	assert.Equal(t, "/permission/perm_789/reply", gotPath)

	var reply permissionReply
	assert.NoError(t, json.Unmarshal(gotBody, &reply))
	assert.Equal(t, "always", reply.Reply)
}

func TestSubscribeHappyPath(t *testing.T) {
	t.Parallel()

	// SSE server that sends 3 events then closes the connection.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/event", r.URL.Path)
		assert.Equal(t, "text/event-stream", r.Header.Get("Accept"))

		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		events := []string{
			`{"type":"server.connected","properties":{}}`,
			`{"type":"message.part.delta","properties":{"delta":"hello "}}`,
			`{"type":"session.status","properties":{"type":"idle"}}`,
		}
		for _, e := range events {
			fmt.Fprintf(w, "data: %s\n\n", e)
			flusher.Flush()
		}
		// Close connection — goroutine will detect EOF and close channel.
	}))
	defer srv.Close()

	c := NewClient(srv.URL)
	ch, err := c.Subscribe(t.Context())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	var got []Event
	for ev := range ch {
		got = append(got, ev)
	}

	assert.Len(t, got, 3)
	assert.Equal(t, "server.connected", got[0].Type)
	assert.Equal(t, "message.part.delta", got[1].Type)
	assert.Equal(t, "session.status", got[2].Type)

	// Verify properties are preserved as raw JSON.
	assert.JSONEq(t, `{"delta":"hello "}`, string(got[1].Properties))
}

func TestSubscribeContextCancel(t *testing.T) {
	t.Parallel()

	// SSE server that blocks until the client disconnects.
	var wg sync.WaitGroup
	wg.Add(1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		fmt.Fprintf(w, "data: %s\n\n", `{"type":"server.connected","properties":{}}`)
		flusher.Flush()

		// Signal that the first event was sent.
		wg.Done()

		// Block until client disconnects.
		<-r.Context().Done()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(t.Context())
	c := NewClient(srv.URL)
	ch, err := c.Subscribe(ctx)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// Wait for the first event to confirm the stream is working.
	ev := <-ch
	assert.Equal(t, "server.connected", ev.Type)

	// Wait for the server handler to be ready before cancelling.
	wg.Wait()

	// Cancel context — channel should close.
	cancel()

	// Drain remaining events (if any) and verify channel closes.
	for range ch {
	}
}

func TestSubscribeServerError(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	c := NewClient(srv.URL)
	_, err := c.Subscribe(t.Context())

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "status 500")
}

func TestSubscribeMalformedEvent(t *testing.T) {
	t.Parallel()

	// Server sends one valid event, one malformed, one valid.
	// The malformed event should be skipped silently.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher := w.(http.Flusher)

		fmt.Fprintf(w, "data: %s\n\n", `{"type":"first","properties":{}}`)
		fmt.Fprintf(w, "data: {invalid json\n\n")
		fmt.Fprintf(w, "data: %s\n\n", `{"type":"third","properties":{}}`)
		flusher.Flush()
	}))
	defer srv.Close()

	c := NewClient(srv.URL)
	ch, err := c.Subscribe(t.Context())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	var got []Event
	for ev := range ch {
		got = append(got, ev)
	}

	assert.Len(t, got, 2)
	assert.Equal(t, "first", got[0].Type)
	assert.Equal(t, "third", got[1].Type)
}
