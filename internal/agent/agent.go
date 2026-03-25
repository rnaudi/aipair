// agent.go — Spawn a child process with piped stdin/stdout/stderr.
//
// Two modes:
//   - Start(): piped I/O mode — stdin/stdout/stderr pipes for direct interaction
//   - StartServer(): server mode — spawns a process that prints a ready URL to stdout
//
// Design: Unlike aitrace's run.Child() which connects the child directly
// to os.Stdin/os.Stdout, this package returns pipes so the caller can
// programmatically read/write the child's I/O. Signal forwarding
// (SIGINT/SIGTERM) works the same way as aitrace.
//
// StartServer is designed for tools like "opencode serve" that spawn an HTTP
// server and print a ready line to stdout containing the listen URL.
package agent

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"
)

// Options configures the child process.
type Options struct {
	Command string
	Args    []string
	Env     []string // extra env vars appended to os.Environ()
}

// Agent represents a running child process with piped I/O.
type Agent struct {
	Stdin  io.WriteCloser
	Stdout io.ReadCloser
	Stderr io.ReadCloser
	cmd    *exec.Cmd
	done   chan struct{}
}

// Start spawns a child process with piped stdin/stdout/stderr.
// The caller must call Wait() to reap the process and release resources.
func Start(opts Options) (*Agent, error) {
	if opts.Command == "" {
		return nil, fmt.Errorf("command is required")
	}

	cmd := exec.Command(opts.Command, opts.Args...)
	cmd.Env = append(os.Environ(), opts.Env...)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("create stdin pipe: %w", err)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}

	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("create stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start child: %w", err)
	}

	a := &Agent{
		Stdin:  stdin,
		Stdout: stdout,
		Stderr: stderr,
		cmd:    cmd,
		done:   make(chan struct{}),
	}

	// Forward signals to child so Ctrl+C propagates correctly.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		for {
			select {
			case sig := <-sigCh:
				_ = cmd.Process.Signal(sig)
			case <-a.done:
				signal.Stop(sigCh)
				return
			}
		}
	}()

	return a, nil
}

// PID returns the child process ID.
func (a *Agent) PID() int {
	return a.cmd.Process.Pid
}

// Wait blocks until the child exits and returns its exit code.
// Releases all resources associated with the process.
func (a *Agent) Wait() (int, error) {
	return waitCmd(a.cmd, a.done, "child")
}

// waitCmd reaps a child process started with cmd.Start and closes done to
// stop signal forwarding. Returns the exit code or an error.
func waitCmd(cmd *exec.Cmd, done chan struct{}, label string) (int, error) {
	waitErr := cmd.Wait()
	close(done)

	if waitErr == nil {
		return 0, nil
	}

	if exitErr, ok := errors.AsType[*exec.ExitError](waitErr); ok {
		return exitErr.ExitCode(), nil
	}

	return 1, fmt.Errorf("wait %s: %w", label, waitErr)
}

// ServerOptions configures a server-mode child process.
type ServerOptions struct {
	Command     string
	Args        []string
	Env         []string      // extra env vars appended to os.Environ()
	Dir         string        // working directory for the child process
	ReadyPrefix string        // stdout line prefix that signals the server is ready (e.g. "listening on")
	Timeout     time.Duration // how long to wait for the ready line (default: 10s)
}

// ServerAgent represents a running server process that reported a URL on stdout.
// The caller must call Wait() or Signal() to manage the process lifecycle.
type ServerAgent struct {
	// URL is the address the server reported on stdout.
	URL string
	cmd *exec.Cmd
	// done is closed when Wait() completes, stopping signal forwarding.
	done chan struct{}
}

// StartServer spawns a child process and waits for it to print a ready line
// to stdout. The ready line must contain ReadyPrefix followed by a URL
// (e.g. "opencode server listening on http://127.0.0.1:4096").
//
// If the process exits before printing the ready line, or if the timeout
// expires, StartServer returns an error.
func StartServer(ctx context.Context, opts ServerOptions) (*ServerAgent, error) {
	if opts.Command == "" {
		return nil, fmt.Errorf("command is required")
	}
	if opts.ReadyPrefix == "" {
		return nil, fmt.Errorf("ready prefix is required")
	}

	timeout := opts.Timeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}

	cmd := exec.CommandContext(ctx, opts.Command, opts.Args...)
	cmd.Env = append(os.Environ(), opts.Env...)
	if opts.Dir != "" {
		cmd.Dir = opts.Dir
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}
	// Let stderr pass through to the parent so the user sees server logs.
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start server: %w", err)
	}

	sa := &ServerAgent{
		cmd:  cmd,
		done: make(chan struct{}),
	}

	// Forward signals to child so Ctrl+C propagates correctly.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		for {
			select {
			case sig := <-sigCh:
				_ = cmd.Process.Signal(sig)
			case <-sa.done:
				signal.Stop(sigCh)
				return
			}
		}
	}()

	// Wait for the ready line or timeout. The process might also exit early
	// (e.g. bad flags), so we race stdout scanning against process exit.
	type readyResult struct {
		url string
		err error
	}
	readyCh := make(chan readyResult, 1)

	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			line := scanner.Text()
			// Extract the URL that follows the prefix.
			// "opencode server listening on http://127.0.0.1:4096"
			//                              ^^^^^^^^^^^^^^^^^^^^^^^^
			_, after, found := strings.Cut(line, opts.ReadyPrefix)
			if !found {
				continue
			}
			after = strings.TrimSpace(after)
			if after == "" {
				readyCh <- readyResult{err: fmt.Errorf("ready line has no URL after prefix %q", opts.ReadyPrefix)}
				return
			}
			readyCh <- readyResult{url: after}
			return
		}
		// Scanner finished without finding the ready line — process likely exited.
		if err := scanner.Err(); err != nil {
			readyCh <- readyResult{err: fmt.Errorf("read stdout: %w", err)}
		} else {
			readyCh <- readyResult{err: fmt.Errorf("process exited before printing ready line")}
		}
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case result := <-readyCh:
		if result.err != nil {
			// Kill the process since it didn't start correctly.
			_ = cmd.Process.Signal(syscall.SIGTERM)
			go func() { cmd.Wait(); close(sa.done) }()
			return nil, fmt.Errorf("wait for ready: %w", result.err)
		}
		sa.URL = result.url
		return sa, nil

	case <-timer.C:
		_ = cmd.Process.Signal(syscall.SIGTERM)
		go func() { cmd.Wait(); close(sa.done) }()
		return nil, fmt.Errorf("timeout waiting for ready line after %s", timeout)

	case <-ctx.Done():
		_ = cmd.Process.Signal(syscall.SIGTERM)
		go func() { cmd.Wait(); close(sa.done) }()
		return nil, fmt.Errorf("context cancelled: %w", ctx.Err())
	}
}

// PID returns the server process ID.
func (sa *ServerAgent) PID() int {
	return sa.cmd.Process.Pid
}

// Wait blocks until the server process exits and returns its exit code.
// Releases all resources associated with the process.
func (sa *ServerAgent) Wait() (int, error) {
	return waitCmd(sa.cmd, sa.done, "server")
}

// Signal sends a signal to the server process.
func (sa *ServerAgent) Signal(sig os.Signal) error {
	return sa.cmd.Process.Signal(sig)
}
