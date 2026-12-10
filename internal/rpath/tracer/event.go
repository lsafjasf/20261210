package tracer

import (
	"syscall"
	"time"

	"rpath/internal/rpath/profile"
	rpathsys "rpath/internal/rpath/syscall"
)

const (
	ptraceEventFork   = 1
	ptraceEventVFork  = 2
	ptraceEventClone  = 3
	ptraceEventExec   = 4
	ptraceEventExit   = 6
	syscallStopSignal = 0x85 // SIGTRAP | PTRACE_O_TRACESYSGOOD
)

func (t *Tracer) handleWait(pid int, status syscall.WaitStatus, store *profile.Store) {
	t.addTID(pid)
	raw := uint32(status)
	stopByte := (raw >> 8) & 0xff
	ptraceEvent := int((raw >> 16) & 0xff)

	if status.Exited() {
		t.verbosef("tid=%d exited code=%d", pid, status.ExitStatus())
		t.removeTID(pid)
		return
	}
	if status.Signaled() {
		t.verbosef("tid=%d signaled signal=%d", pid, status.Signal())
		t.removeTID(pid)
		return
	}
	if !status.Stopped() {
		return
	}

	if ptraceEvent != 0 {
		t.handlePtraceEvent(pid, ptraceEvent)
		_ = t.continueSyscall(pid, 0)
		return
	}

	switch stopByte {
	case syscallStopSignal:
		t.handleSyscallStop(pid, store)
	case uint32(syscall.SIGTRAP):
		// Initial stop of a newly cloned/attached thread. Apply options and
		// enter syscall tracing; the first subsequent stop is syscall entry.
		_ = t.setOptions(pid)
		_ = t.continueSyscall(pid, 0)
	case uint32(syscall.SIGSTOP):
		_ = t.continueSyscall(pid, 0)
	default:
		signal := int(stopByte)
		if signal == int(syscall.SIGTRAP) {
			signal = 0
		}
		_ = t.continueSyscall(pid, signal)
	}
}

func (t *Tracer) handlePtraceEvent(pid, event int) {
	switch event {
	case ptraceEventClone, ptraceEventFork, ptraceEventVFork:
		if msg, err := syscall.PtraceGetEventMsg(pid); err == nil && msg != 0 {
			t.addTID(int(msg))
			t.verbosef("pid=%d trace event=%d new-tid=%d", pid, event, msg)
		} else {
			t.verbosef("pid=%d trace event=%d", pid, event)
		}
	case ptraceEventExec:
		t.verbosef("pid=%d exec event", pid)
	case ptraceEventExit:
		t.verbosef("pid=%d ptrace exit event", pid)
	default:
		t.verbosef("pid=%d ptrace event=%d", pid, event)
	}
}

func (t *Tracer) handleSyscallStop(pid int, store *profile.Store) {
	var regs syscall.PtraceRegs
	if err := syscall.PtraceGetRegs(pid, &regs); err != nil {
		t.verbosef("get regs tid=%d: %v", pid, err)
		_ = t.continueSyscall(pid, 0)
		return
	}

	t.mu.Lock()
	entering := !t.enter[pid]
	t.enter[pid] = entering
	t.mu.Unlock()

	if entering {
		number := int(regs.Orig_rax)
		if !rpathsys.Included(number, t.cfg.AllSyscalls) {
			t.mu.Lock()
			delete(t.active, pid)
			t.mu.Unlock()
			_ = t.continueSyscall(pid, 0)
			return
		}
		stack := t.captureStack(pid, regs)
		caller := fmtAddr(regs.Rip)
		if len(stack) > 0 {
			caller = t.resolver.Resolve(stack[0])
		}
		call := &activeCall{
			nr:     number,
			name:   rpathsys.Name(number),
			start:  time.Now(),
			args:   [6]uint64{regs.Rdi, regs.Rsi, regs.Rdx, regs.R10, regs.R8, regs.R9},
			stack:  stack,
			caller: caller,
		}
		t.mu.Lock()
		t.active[pid] = call
		t.mu.Unlock()
		_ = t.continueSyscall(pid, 0)
		return
	}

	t.mu.Lock()
	call := t.active[pid]
	delete(t.active, pid)
	t.enter[pid] = false
	t.mu.Unlock()

	if call != nil {
		frames := t.resolveStack(call.stack)
		store.Add(profile.Event{
			Name:     call.name,
			Duration: time.Since(call.start),
			Caller:   call.caller,
			Stack:    frames,
		})
		if t.cfg.Verbose {
			t.verbosef("event tid=%d %s duration=%s path-frames=%d", pid, call.name, time.Since(call.start), len(frames))
		}
	}
	_ = t.continueSyscall(pid, 0)
}

func fmtAddr(addr uint64) string {
	return "0x" + formatHex(addr)
}

func formatHex(value uint64) string {
	const digits = "0123456789abcdef"
	if value == 0 {
		return "0"
	}
	var buf [16]byte
	i := len(buf)
	for value > 0 {
		i--
		buf[i] = digits[value&0xf]
		value >>= 4
	}
	return string(buf[i:])
}
