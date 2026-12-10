// Package symbols resolves runtime addresses in a traced process to module
// and symbol names without loading debug helpers or modifying the target.
package symbols

import (
	"debug/elf"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

type symbol struct {
	addr uint64
	size uint64
	name string
}

type mapping struct {
	start uint64
	end   uint64
	bias  int64
	path  string
	vdso  bool
	syms  []symbol
}

// Resolver owns a read-only /proc/<pid>/mem handle and cached ELF maps.
type Resolver struct {
	pid   int
	mem   *os.File
	mu    sync.Mutex
	maps  []mapping
	cache map[uint64]string
	elf   map[string][]symbol
}

// Open creates a resolver for a live process and loads its executable maps.
func Open(pid int) (*Resolver, error) {
	mem, err := os.OpenFile(fmt.Sprintf("/proc/%d/mem", pid), os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	r := &Resolver{pid: pid, mem: mem, cache: make(map[uint64]string), elf: make(map[string][]symbol)}
	if err := r.loadMaps(); err != nil {
		_ = mem.Close()
		return nil, err
	}
	return r, nil
}

// Close releases the process memory handle.
func (r *Resolver) Close() error {
	if r.mem == nil {
		return nil
	}
	return r.mem.Close()
}

// ReadAt reads target memory at a virtual address.
func (r *Resolver) ReadAt(addr uint64, buf []byte) (int, error) {
	return r.mem.ReadAt(buf, int64(addr))
}

// IsExecutable reports whether addr belongs to an executable mapping.
func (r *Resolver) IsExecutable(addr uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range r.maps {
		if addr >= m.start && addr < m.end {
			return true
		}
	}
	return false
}

func (r *Resolver) loadMaps() error {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/maps", r.pid))
	if err != nil {
		return err
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 5 || !strings.Contains(fields[1], "x") {
			continue
		}
		rangeParts := strings.Split(fields[0], "-")
		if len(rangeParts) != 2 {
			continue
		}
		start, err1 := strconv.ParseUint(rangeParts[0], 16, 64)
		end, err2 := strconv.ParseUint(rangeParts[1], 16, 64)
		offset, err3 := strconv.ParseUint(fields[2], 16, 64)
		if err1 != nil || err2 != nil || err3 != nil {
			continue
		}
		path := ""
		if len(fields) >= 6 {
			path = strings.Join(fields[5:], " ")
		}
		m := mapping{start: start, end: end, bias: int64(start) - int64(offset), path: path}
		switch {
		case path == "[vdso]":
			m.vdso = true
		case path != "" && !strings.HasPrefix(path, "["):
			clean := strings.TrimSuffix(path, " (deleted)")
			m.syms = r.elfSymbols(clean)
		}
		r.maps = append(r.maps, m)
	}
	return nil
}

func (r *Resolver) elfSymbols(path string) []symbol {
	r.mu.Lock()
	if syms, ok := r.elf[path]; ok {
		r.mu.Unlock()
		return syms
	}
	r.mu.Unlock()

	var syms []symbol
	if f, err := elf.Open(path); err == nil {
		if values, err := f.Symbols(); err == nil {
			for _, s := range values {
				if s.Name != "" && s.Value != 0 {
					syms = append(syms, symbol{addr: s.Value, size: s.Size, name: s.Name})
				}
			}
		}
		if dynamic, err := f.DynamicSymbols(); err == nil {
			for _, s := range dynamic {
				if s.Name != "" && s.Value != 0 {
					syms = append(syms, symbol{addr: s.Value, size: s.Size, name: s.Name})
				}
			}
		}
		_ = f.Close()
	}
	sort.Slice(syms, func(i, j int) bool {
		if syms[i].addr != syms[j].addr {
			return syms[i].addr < syms[j].addr
		}
		return syms[i].size > syms[j].size
	})
	unique := syms[:0]
	for _, s := range syms {
		if len(unique) > 0 && unique[len(unique)-1].addr == s.addr && unique[len(unique)-1].name == s.name {
			continue
		}
		unique = append(unique, s)
	}
	r.mu.Lock()
	r.elf[path] = unique
	r.mu.Unlock()
	return unique
}

// Resolve returns a human-readable location for a runtime address.
func (r *Resolver) Resolve(addr uint64) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if text, ok := r.cache[addr]; ok {
		return text
	}
	text := fmt.Sprintf("0x%x", addr)
	for _, m := range r.maps {
		if addr < m.start || addr >= m.end {
			continue
		}
		if m.vdso {
			text = fmt.Sprintf("[vdso]+%#x", addr-m.start)
			break
		}
		if m.path == "" {
			text = fmt.Sprintf("anon+%#x", addr-m.start)
			break
		}
		elfAddr := int64(addr) - m.bias
		if elfAddr >= 0 {
			if name, offset, ok := nearestSymbol(m.syms, uint64(elfAddr)); ok {
				base := filepath.Base(m.path)
				if offset == 0 {
					text = base + "!" + name
				} else {
					text = fmt.Sprintf("%s!%s+%#x", base, name, offset)
				}
				break
			}
		}
		text = fmt.Sprintf("%s+%#x", filepath.Base(m.path), addr-m.start)
		break
	}
	r.cache[addr] = text
	return text
}

func nearestSymbol(syms []symbol, addr uint64) (string, uint64, bool) {
	idx := sort.Search(len(syms), func(i int) bool { return syms[i].addr > addr }) - 1
	if idx < 0 {
		return "", 0, false
	}
	s := syms[idx]
	if s.size > 0 && addr >= s.addr+s.size {
		return "", 0, false
	}
	return s.name, addr - s.addr, true
}
