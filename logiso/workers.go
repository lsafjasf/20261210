package logiso

import "time"

// laneItem multiplexes log entries and ordered barrier commands on one channel
// so that a Switch/Flush/Close always happens after earlier enqueued entries.
type laneItem struct {
	entry  Entry
	isCtrl bool
	ctrl   controlMsg
}

// durableWorker owns the audit lane. It has its own goroutine, channel and
// memory gate, so a stalled destination can never consume resources reserved
// for request processing beyond the durable lane's bounded buffer.
func (l *Logger) durableWorker(initial Sink) {
	defer l.wg.Done()
	sink := initial
	for item := range l.durableCh {
		if item.isCtrl {
			sink = l.handleControl(sink, item.ctrl)
			if sink == nil {
				return
			}
			continue
		}
		l.writeDurable(sink, item.entry)
	}
}

func (l *Logger) writeDurable(sink Sink, e Entry) {
	for {
		err := sink.Write(e)
		if err == nil {
			l.releaseDurable(e)
			l.delivered.Add(1)
			return
		}
		l.writeErr.Add(1)
		// Memory stays reserved while the entry is undelivered, propagating
		// bounded backpressure instead of silently losing audit data.
		time.Sleep(l.cfg.WriteRetry)
	}
}

// droppableWorker drains the best-effort lane. Failures and full buffers drop
// entries rather than blocking request goroutines.
func (l *Logger) droppableWorker(initial Sink) {
	defer l.wg.Done()
	sink := initial
	for item := range l.droppableCh {
		if item.isCtrl {
			sink = l.handleControl(sink, item.ctrl)
			if sink == nil {
				return
			}
			continue
		}
		if err := sink.Write(item.entry); err != nil {
			l.writeErr.Add(1)
		}
		l.releaseDroppable(item.entry)
	}
}

func (l *Logger) releaseDroppable(e Entry) {
	l.totalGate.release(int64(e.Size))
	l.dropGate.release(int64(e.Size))
}

func (l *Logger) releaseDurable(e Entry) {
	l.totalGate.release(int64(e.Size))
	l.auditGate.release(int64(e.Size))
}

// handleControl applies a barrier command already ordered behind every entry
// that was enqueued before it, then signals completion to the control loop.
func (l *Logger) handleControl(current Sink, msg controlMsg) Sink {
	switch msg.kind {
	case ctrlSwitch:
		if msg.done != nil {
			close(msg.done)
		}
		return msg.sink
	case ctrlFlush:
		if msg.done != nil {
			close(msg.done)
		}
		return current
	case ctrlClose:
		if msg.done != nil {
			close(msg.done)
		}
		return nil
	default:
		return current
	}
}
