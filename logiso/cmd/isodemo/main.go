// isodemo exercises the isolated logging pipeline: it floods low-level
// traffic at a slow destination, swaps the sink online, and prints stats that
// demonstrate audit completeness and bounded memory.
package main

import (
	"fmt"
	"os"
	"sync"
	"time"

	"logiso"
)

type consoleSink struct {
	name string
	mu   sync.Mutex
}

func (c *consoleSink) Write(e logiso.Entry) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	fmt.Fprintf(os.Stdout, "[%s] %s seq=%d %s\n", c.name, e.Level, e.Sequence, e.Message)
	return nil
}

func (c *consoleSink) Close() error { return nil }

func main() {
	cfg := logiso.Config{
		DurableQueue:     1024,
		DroppableQueue:   2048,
		TotalMemoryBytes: logiso.DefaultTotalMemoryBytes,
		AuditMemoryBytes: logiso.DefaultAuditMemoryBytes,
	}
	logger := logiso.New(&consoleSink{name: "old"}, cfg)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				logger.Debug("low-level noise", map[string]any{"w": id, "i": i})
				if i%50 == 0 {
					logger.Audit("security event", map[string]any{"w": id, "i": i})
				}
				time.Sleep(20 * time.Microsecond)
			}
		}(w)
	}

	time.Sleep(100 * time.Millisecond)
	if err := logger.SwitchSink(&consoleSink{name: "new"}); err != nil {
		panic(err)
	}
	time.Sleep(100 * time.Millisecond)

	close(stop)
	wg.Wait()
	if err := logger.Flush(); err != nil {
		panic(err)
	}
	s := logger.Stats()
	if err := logger.Close(); err != nil {
		panic(err)
	}

	fmt.Printf("\nswitches=%d audit enqueued=%d delivered=%d drops=%d writeErrors=%d peakMem=%d bytes\n",
		s.Switches, s.DurableEnqueued, s.DurableDelivered,
		s.DroppableDropped, s.SinkWriteErrors, s.PeakMemory)
}
