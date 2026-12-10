package tracer

import (
	"encoding/binary"
	"syscall"
)

const stackScanBytes = 96 * 1024
const stackChunk = 4096

// captureStack returns candidate return addresses ordered from the immediate
// caller toward older frames. Frame pointers are tried first; when the chain
// is short or unavailable, a bounded stack scan recovers return addresses.
func (t *Tracer) captureStack(pid int, regs syscall.PtraceRegs) []uint64 {
	maxFrames := t.cfg.MaxFrames
	if maxFrames <= 0 {
		maxFrames = 32
	}

	frames := make([]uint64, 0, maxFrames)
	seen := make(map[uint64]bool)
	add := func(addr uint64) {
		if addr == 0 || addr >= 0x800000000000 || seen[addr] || len(frames) >= maxFrames {
			return
		}
		if !t.resolver.IsExecutable(addr) {
			return
		}
		seen[addr] = true
		frames = append(frames, addr)
	}

	rbp := regs.Rbp
	for i := 0; i < maxFrames; i++ {
		var word [16]byte
		if _, err := t.resolver.ReadAt(rbp, word[:]); err != nil {
			break
		}
		savedBP := binary.LittleEndian.Uint64(word[0:8])
		returnAddr := binary.LittleEndian.Uint64(word[8:16])
		add(returnAddr)
		if savedBP <= rbp || savedBP >= 0x800000000000 {
			break
		}
		rbp = savedBP
	}

	frameChainOK := len(frames) >= 2
	if t.cfg.ScanStack || !frameChainOK {
		scan := make([]byte, stackChunk)
		for offset := uint64(0); offset < stackScanBytes; offset += stackChunk {
			addr := regs.Rsp + offset
			n, err := t.resolver.ReadAt(addr, scan)
			if n <= 0 {
				break
			}
			for pos := 0; pos+8 <= n; pos += 8 {
				add(binary.LittleEndian.Uint64(scan[pos : pos+8]))
			}
			if err != nil {
				break
			}
		}
	}
	return frames
}

func (t *Tracer) resolveStack(raw []uint64) []string {
	frames := make([]string, 0, len(raw))
	for _, addr := range raw {
		frames = append(frames, t.resolver.Resolve(addr))
	}
	return frames
}
