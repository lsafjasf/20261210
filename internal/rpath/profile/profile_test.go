package profile

import (
	"strings"
	"testing"
	"time"
)

func TestStoreAggregatesPathTreeAndReports(t *testing.T) {
	store := NewStore()
	event := Event{
		Name:     "clock_nanosleep",
		Duration: 12 * time.Millisecond,
		Caller:   "service!handleRequest+0x10",
		Stack:    []string{"libc!clock_nanosleep+0x20", "service!handleRequest+0x10"},
	}
	store.Add(event)
	store.Add(event)

	if got := store.Events(); got != 2 {
		t.Fatalf("Events()=%d, want 2", got)
	}
	tree := store.Tree()
	if tree.Count != 2 || tree.TotalUS != 24000 {
		t.Fatalf("root count=%d total_us=%d", tree.Count, tree.TotalUS)
	}
	clock := tree.Children["service!handleRequest+0x10"].
		Children["libc!clock_nanosleep+0x20"].
		Children["syscall:clock_nanosleep"]
	if clock.Count != 2 || clock.SelfUS != 24000 {
		t.Fatalf("clock leaf count=%d self_us=%d", clock.Count, clock.SelfUS)
	}
	folded := store.Folded()
	if !strings.Contains(folded, "service!handleRequest+0x10;libc!clock_nanosleep+0x20;syscall:clock_nanosleep 2") {
		t.Fatalf("unexpected folded report:\n%s", folded)
	}
	summary := store.Summary()
	for _, want := range []string{"外部调用事件总数: 2", "service!handleRequest+0x10: calls=2", "clock_nanosleep: calls=2"} {
		if !strings.Contains(summary, want) {
			t.Fatalf("summary missing %q\n%s", want, summary)
		}
	}
}
