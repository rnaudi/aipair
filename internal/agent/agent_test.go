// agent_test.go — Tests for agent spawning (piped I/O mode and server mode).
package agent

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestStartEcho(t *testing.T) {
	t.Parallel()

	a, err := Start(Options{
		Command: "echo",
		Args:    []string{"hello"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	out, err := io.ReadAll(a.Stdout)
	assert.NoError(t, err)
	assert.Equal(t, "hello\n", string(out))

	exitCode, err := a.Wait()
	assert.NoError(t, err)
	assert.Equal(t, 0, exitCode)
}

func TestStartCatPipe(t *testing.T) {
	t.Parallel()

	a, err := Start(Options{Command: "cat"})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	_, err = a.Stdin.Write([]byte("foo\n"))
	assert.NoError(t, err)
	assert.NoError(t, a.Stdin.Close())

	out, err := io.ReadAll(a.Stdout)
	assert.NoError(t, err)
	assert.Equal(t, "foo\n", string(out))

	exitCode, err := a.Wait()
	assert.NoError(t, err)
	assert.Equal(t, 0, exitCode)
}

func TestStartExtraEnv(t *testing.T) {
	t.Parallel()

	a, err := Start(Options{
		Command: "sh",
		Args:    []string{"-c", "echo $TEST_VAR"},
		Env:     []string{"TEST_VAR=hello_world"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	out, err := io.ReadAll(a.Stdout)
	assert.NoError(t, err)
	assert.Equal(t, "hello_world\n", string(out))

	exitCode, err := a.Wait()
	assert.NoError(t, err)
	assert.Equal(t, 0, exitCode)
}

func TestStartNonZeroExit(t *testing.T) {
	t.Parallel()

	a, err := Start(Options{
		Command: "sh",
		Args:    []string{"-c", "exit 42"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	exitCode, err := a.Wait()
	assert.NoError(t, err)
	assert.Equal(t, 42, exitCode)
}

func TestStartEmptyCommand(t *testing.T) {
	t.Parallel()

	_, err := Start(Options{})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "command is required")
}

func TestPID(t *testing.T) {
	t.Parallel()

	a, err := Start(Options{Command: "cat"})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}

	assert.Greater(t, a.PID(), 0)

	assert.NoError(t, a.Stdin.Close())
	_, err = a.Wait()
	assert.NoError(t, err)
}

// --- StartServer tests ---

func TestStartServerHappyPath(t *testing.T) {
	t.Parallel()

	// Simulate a server that prints a ready line to stdout after some output.
	sa, err := StartServer(t.Context(), ServerOptions{
		Command:     "sh",
		Args:        []string{"-c", `echo "booting up..." && echo "server listening on http://127.0.0.1:4096"`},
		ReadyPrefix: "server listening on ",
		Timeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}

	assert.Equal(t, "http://127.0.0.1:4096", sa.URL)
	assert.Greater(t, sa.PID(), 0)

	exitCode, err := sa.Wait()
	assert.NoError(t, err)
	assert.Equal(t, 0, exitCode)
}

func TestStartServerPrefixInMiddle(t *testing.T) {
	t.Parallel()

	// Ready prefix might appear mid-line (e.g. with a timestamp prefix).
	sa, err := StartServer(t.Context(), ServerOptions{
		Command:     "sh",
		Args:        []string{"-c", `echo "[2025-01-01] server ready at http://localhost:8080"`},
		ReadyPrefix: "server ready at ",
		Timeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}

	assert.Equal(t, "http://localhost:8080", sa.URL)

	_, err = sa.Wait()
	assert.NoError(t, err)
}

func TestStartServerTimeout(t *testing.T) {
	t.Parallel()

	// Process runs but never prints the ready line.
	_, err := StartServer(t.Context(), ServerOptions{
		Command:     "sh",
		Args:        []string{"-c", "sleep 60"},
		ReadyPrefix: "ready on ",
		Timeout:     100 * time.Millisecond,
	})

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "timeout waiting for ready line")
}

func TestStartServerExitBeforeReady(t *testing.T) {
	t.Parallel()

	// Process prints something but exits before the ready line.
	_, err := StartServer(t.Context(), ServerOptions{
		Command:     "sh",
		Args:        []string{"-c", `echo "starting..." && echo "oops, failed"`},
		ReadyPrefix: "ready on ",
		Timeout:     5 * time.Second,
	})

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "process exited before printing ready line")
}

func TestStartServerEmptyURL(t *testing.T) {
	t.Parallel()

	// Process prints the prefix but no URL after it.
	_, err := StartServer(t.Context(), ServerOptions{
		Command:     "sh",
		Args:        []string{"-c", `echo "ready on "`},
		ReadyPrefix: "ready on ",
		Timeout:     5 * time.Second,
	})

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "ready line has no URL after prefix")
}

func TestStartServerEmptyCommand(t *testing.T) {
	t.Parallel()

	_, err := StartServer(t.Context(), ServerOptions{
		ReadyPrefix: "ready",
	})

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "command is required")
}

func TestStartServerEmptyPrefix(t *testing.T) {
	t.Parallel()

	_, err := StartServer(t.Context(), ServerOptions{
		Command: "echo",
	})

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "ready prefix is required")
}

func TestStartServerEnvVars(t *testing.T) {
	t.Parallel()

	// Verify env vars are passed to the server process.
	sa, err := StartServer(t.Context(), ServerOptions{
		Command:     "sh",
		Args:        []string{"-c", `echo "listening on $MY_URL"`},
		Env:         []string{"MY_URL=http://127.0.0.1:9999"},
		ReadyPrefix: "listening on ",
		Timeout:     5 * time.Second,
	})
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}

	assert.Equal(t, "http://127.0.0.1:9999", sa.URL)

	_, err = sa.Wait()
	assert.NoError(t, err)
}

func TestStartServerContextCancel(t *testing.T) {
	t.Parallel()

	// Cancel context before calling StartServer — it should fail immediately
	// without hanging. The exact error varies (context cancelled vs process
	// exit) depending on goroutine scheduling, so we only assert it errors.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := StartServer(ctx, ServerOptions{
		Command:     "sleep",
		Args:        []string{"60"},
		ReadyPrefix: "ready on ",
		Timeout:     5 * time.Second,
	})

	assert.Error(t, err)
}
