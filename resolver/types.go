package resolver

import "time"

// Address is a single resolved upstream endpoint.
type Address struct {
	Host string
	Port int
}

// Key returns a stable identity for the address.
func (a Address) Key() string {
	return a.Host + ":" + itoa(a.Port)
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [12]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// Generation is one immutable set of resolution results. Two generations
// (old and new) are served in parallel during the phase-out window.
type Generation struct {
	ID        uint64
	Addrs     []Address
	CreatedAt time.Time
}

// contains reports whether the generation still carries the address.
func (g *Generation) contains(k string) bool {
	if g == nil {
		return false
	}
	for _, a := range g.Addrs {
		if a.Key() == k {
			return true
		}
	}
	return false
}

// snapshot is the atomically swapped view used by readers. It is the
// unit of the parallel-serving window: while NewWeight < 1 both
// generations carry traffic.
type snapshot struct {
	old *Generation
	new *Generation
	// newWeight in [0,1]: probability a lookup is served from the new
	// generation. 1 - newWeight is served from the old generation.
	newWeight float64
	// health holds the last known health bit per address key. An
	// address absent from the map is treated as healthy until the
	// checker has observed it.
	health map[string]bool
}

func (s *snapshot) healthy(k string) bool {
	h, ok := s.health[k]
	return !ok || h
}
