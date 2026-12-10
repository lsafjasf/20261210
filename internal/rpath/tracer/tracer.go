// Package tracer implements a low-overhead Linux ptrace path sampler.
package tracer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"syscall"
	"time"

	"rpath/internal/rpath/profile"
	"rpath/internal/rpath/symbols"
)

// Config controls tracing and stack reconstruction.
type Config struct {
	PID         int
	Exe         string
	Args        []string
	AllSyscalls bool
	MaxFrames   int
	ScanStack   bool
	Verbose     bool
}

// Result summarizes a tracing run.
type Result struct {
	Events  int64
	Threads int
	Reason  string
}

type activeCall struct {
	nr     int
	name   string
	start  time.Time
	args   [6]uint64
	stack  []uint64
	caller string
}

// Tracer owns ptrace state for one process group.
type Tracer struct {
	cfg      Config
	resolver *symbols.Resolver

	mu           sync.Mutex
	enter        map[int]bool
	active       map[int]*activeCall
	tids         map[int]struct{}
	closed       bool
	targetPID    int
	targetExited bool
}

func newTracer(cfg Config, pid int) *Tracer {
	return &Tracer{
		cfg:       cfg,
		targetPID: pid,
		enter:     make(map[int]bool),
		active:    make(map[int]*activeCall),
		tids:      make(map[int]struct{}),
	}
}

func (t *Tracer) openResolver(pid int) error {
	resolver, err := symbols.Open(pid)
	if err != nil {
		return fmt.Errorf("open target memory: %w", err)
	}
	t.resolver = resolver
	return nil
}

// Launch starts exe as a traced child.
func Launch(cfg Config) (*Tracer, error) {
	if cfg.Exe == "" {
		return nil, errors.New("target executable is required")
	}
	runtime.LockOSThread()
	argv := append([]string{cfg.Exe}, cfg.Args...)
	attr := &syscall.ProcAttr{
		Env: os.Environ(),
		Files: []uintptr{
			uintptr(os.Stdin.Fd()),
			uintptr(os.Stdout.Fd()),
			uintptr(os.Stderr.Fd()),
		},
		Sys: &syscall.SysProcAttr{Ptrace: true},
	}
	pid, err := syscall.ForkExec(cfg.Exe, argv, attr)
	if err != nil {
		return nil, fmt.Errorf("start target %s: %w", cfg.Exe, err)
	}
	t := newTracer(cfg, pid)
	if err := t.openResolver(pid); err != nil {
		_ = syscall.Kill(pid, syscall.SIGKILL)
		_, _ = syscall.Wait4(pid, nil, 0, nil)
		_ = t.Close()
		return nil, err
	}

	var status syscall.WaitStatus
	if _, err := syscall.Wait4(pid, &status, 0, nil); err != nil {
		_ = t.Close()
		return nil, fmt.Errorf("wait for initial stop: %w", err)
	}
	t.addTID(pid)
	t.verbosef("initial stop pid=%d stop=%d", pid, status.StopSignal())
	if err := t.setOptions(pid); err != nil {
		_ = t.Close()
		return nil, fmt.Errorf("set ptrace options: %w", err)
	}
	if err := t.continueSyscall(pid, 0); err != nil {
		_ = t.Close()
		return nil, fmt.Errorf("resume initial stop: %w", err)
	}
	return t, nil
}

// Attach attaches to every thread of an existing process.
func Attach(cfg Config, pid int) (*Tracer, error) {
	t := newTracer(cfg, pid)
	runtime.LockOSThread()
	entries, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", pid))
	if err != nil {
		return nil, fmt.Errorf("read tasks for pid %d: %w", pid, err)
	}
	for _, entry := range entries {
		tid, parseErr := strconv.Atoi(entry.Name())
		if parseErr != nil {
			continue
		}
		if err := syscall.PtraceAttach(tid); err != nil && !errors.Is(err, syscall.ESRCH) {
			t.verbosef("attach tid=%d: %v", tid, err)
			continue
		}
		var status syscall.WaitStatus
		if _, waitErr := syscall.Wait4(tid, &status, 0, nil); waitErr == nil {
			t.addTID(tid)
			if err := t.setOptions(tid); err == nil {
				_ = t.continueSyscall(tid, 0)
			}
		}
	}
	if err := t.openResolver(pid); err != nil {
		_ = t.Close()
		return nil, err
	}
	return t, nil
}

// Run processes ptrace events until ctx is canceled or the leader exits.
func (t *Tracer) Run(ctx context.Context, store *profile.Store) Result {
	reason := "target-exited"
	watchDone := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			// A blocking wait4 has no timeout. A SIGSTOP to the tracee creates
			// a wait event on the locked ptrace thread without killing it.
			_ = syscall.Kill(t.targetPID, syscall.SIGSTOP)
		case <-watchDone:
		}
	}()
	defer close(watchDone)
	for {
		if ctx.Err() != nil {
			reason = "timeout"
			break
		}
		var status syscall.WaitStatus
		wpid, err := syscall.Wait4(-1, &status, syscall.WALL, nil)
		if err != nil {
			if errors.Is(err, syscall.ECHILD) {
				reason = "no-tracees"
				break
			}
			continue
		}
		t.handleWait(wpid, status, store)
		t.mu.Lock()
		exited := t.targetExited
		t.mu.Unlock()
		if exited && wpid == t.targetPID && status.Exited() {
			reason = "target-exited"
			break
		}
	}
	return Result{Events: store.Events(), Threads: t.ThreadCount(), Reason: reason}
}

// ThreadCount returns the number of known traced tids.
func (t *Tracer) ThreadCount() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.tids)
}

// TargetPID returns the launched or attached leader PID.
func (t *Tracer) TargetPID() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.targetPID
}

// Close detaches all tracees and closes target memory.
func (t *Tracer) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	pids := make([]int, 0, len(t.tids)+1)
	for pid := range t.tids {
		pids = append(pids, pid)
	}
	if _, ok := t.tids[t.targetPID]; !ok {
		pids = append(pids, t.targetPID)
	}
	t.mu.Unlock()

	var firstErr error
	for _, pid := range pids {
		if err := syscall.PtraceDetach(pid); err != nil && !errors.Is(err, syscall.ESRCH) {
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if t.resolver != nil {
		_ = t.resolver.Close()
	}
	return firstErr
}

func (t *Tracer) addTID(pid int) {
	t.mu.Lock()
	t.tids[pid] = struct{}{}
	t.mu.Unlock()
}

func (t *Tracer) removeTID(pid int) {
	t.mu.Lock()
	delete(t.tids, pid)
	delete(t.enter, pid)
	delete(t.active, pid)
	if pid == t.targetPID {
		t.targetExited = true
	}
	t.mu.Unlock()
}

func (t *Tracer) setOptions(pid int) error {
	options := syscall.PTRACE_O_TRACESYSGOOD |
		syscall.PTRACE_O_TRACEFORK |
		syscall.PTRACE_O_TRACEVFORK |
		syscall.PTRACE_O_TRACECLONE |
		syscall.PTRACE_O_TRACEEXEC |
		syscall.PTRACE_O_TRACEEXIT
	return syscall.PtraceSetOptions(pid, options)
}

func (t *Tracer) continueSyscall(pid, signal int) error {
	if err := syscall.PtraceSyscall(pid, signal); err != nil && !errors.Is(err, syscall.ESRCH) {
		return err
	}
	return nil
}

func (t *Tracer) verbosef(format string, args ...any) {
	if t.cfg.Verbose {
		fmt.Fprintf(os.Stderr, "rpath: "+format+"\n", args...)
	}
}
