// Package profile aggregates completed external calls into stable path trees
// and renders JSON, folded stacks and a Chinese text summary.
package profile

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Event is one completed syscall with its sampled caller stack. Stack is
// ordered from the innermost return address to the outermost frame.
type Event struct {
	Name     string
	Duration time.Duration
	Caller   string
	Stack    []string
}

type aggregate struct {
	Calls   int64
	TotalNS int64
	MaxNS   int64
}

type pathAggregate struct {
	Parts   []string
	Calls   int64
	TotalNS int64
	MaxNS   int64
}

// Store is a concurrency-safe in-memory path profile.
type Store struct {
	mu       sync.RWMutex
	paths    map[string]*pathAggregate
	callers  map[string]*aggregate
	syscalls map[string]*aggregate
	events   int64
}

// NewStore creates an empty profile store.
func NewStore() *Store {
	return &Store{
		paths:    make(map[string]*pathAggregate),
		callers:  make(map[string]*aggregate),
		syscalls: make(map[string]*aggregate),
	}
}

// Events returns the number of completed events.
func (s *Store) Events() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.events
}

// Add merges one completed event into all aggregate views.
func (s *Store) Add(event Event) {
	parts := make([]string, 0, len(event.Stack)+1)
	for i := len(event.Stack) - 1; i >= 0; i-- {
		if event.Stack[i] != "" {
			parts = append(parts, event.Stack[i])
		}
	}
	parts = append(parts, "syscall:"+event.Name)
	key := strings.Join(parts, "\x1f")

	ns := int64(event.Duration)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events++

	path := s.paths[key]
	if path == nil {
		path = &pathAggregate{Parts: parts}
		s.paths[key] = path
	}
	path.Calls++
	path.TotalNS += ns
	if ns > path.MaxNS {
		path.MaxNS = ns
	}

	caller := event.Caller
	if caller == "" {
		caller = "unknown"
	}
	addAggregate(s.callers, caller, ns)
	addAggregate(s.syscalls, event.Name, ns)
}

func addAggregate(m map[string]*aggregate, key string, ns int64) {
	a := m[key]
	if a == nil {
		a = &aggregate{}
		m[key] = a
	}
	a.Calls++
	a.TotalNS += ns
	if ns > a.MaxNS {
		a.MaxNS = ns
	}
}

// Node is the JSON tree node format used by rpath reports.
type Node struct {
	Func     string           `json:"func"`
	Count    int64            `json:"count"`
	TotalUS  int64            `json:"total_us"`
	SelfUS   int64            `json:"self_us"`
	Children map[string]*Node `json:"children,omitempty"`
}

// Tree builds a sorted nested tree from the aggregated paths.
func (s *Store) Tree() *Node {
	s.mu.RLock()
	defer s.mu.RUnlock()

	root := &Node{Func: "root", Children: make(map[string]*Node)}
	for _, path := range s.paths {
		root.Count += path.Calls
		root.TotalUS += microseconds(path.TotalNS)
		node := root
		for i, part := range path.Parts {
			child := node.Children[part]
			if child == nil {
				child = &Node{Func: part, Children: make(map[string]*Node)}
				node.Children[part] = child
			}
			child.Count += path.Calls
			child.TotalUS += microseconds(path.TotalNS)
			if i == len(path.Parts)-1 {
				child.SelfUS += microseconds(path.TotalNS)
			}
			node = child
		}
	}
	sortChildren(root)
	return root
}

func sortChildren(node *Node) {
	if len(node.Children) == 0 {
		return
	}
	names := make([]string, 0, len(node.Children))
	for name := range node.Children {
		names = append(names, name)
	}
	sort.Strings(names)
	sorted := make(map[string]*Node, len(names))
	for _, name := range names {
		child := node.Children[name]
		sortChildren(child)
		sorted[name] = child
	}
	node.Children = sorted
}

// Folded returns standard folded-stack lines with aggregate counts.
func (s *Store) Folded() string {
	s.mu.RLock()
	paths := make([]*pathAggregate, 0, len(s.paths))
	for _, p := range s.paths {
		paths = append(paths, p)
	}
	s.mu.RUnlock()
	sort.Slice(paths, func(i, j int) bool {
		return strings.Join(paths[i].Parts, ";") < strings.Join(paths[j].Parts, ";")
	})
	var b strings.Builder
	for _, p := range paths {
		b.WriteString(strings.Join(p.Parts, ";"))
		b.WriteByte(' ')
		b.WriteString(strconv.FormatInt(p.Calls, 10))
		b.WriteByte('\n')
	}
	return b.String()
}

// Summary renders the Chinese attribution and latency report.
func (s *Store) Summary() string {
	s.mu.RLock()
	callers := make(map[string]*aggregate, len(s.callers))
	syscalls := make(map[string]*aggregate, len(s.syscalls))
	for k, v := range s.callers {
		copy := *v
		callers[k] = &copy
	}
	for k, v := range s.syscalls {
		copy := *v
		syscalls[k] = &copy
	}
	events := s.events
	s.mu.RUnlock()

	var b strings.Builder
	fmt.Fprintf(&b, "外部调用事件总数: %d\n", events)
	b.WriteString("按入口归属:\n")
	writeAggregateList(&b, callers)
	b.WriteString("分类耗时:\n")
	writeAggregateList(&b, syscalls)
	return b.String()
}

func writeAggregateList(b *strings.Builder, values map[string]*aggregate) {
	type row struct {
		name string
		a    *aggregate
	}
	rows := make([]row, 0, len(values))
	for name, a := range values {
		rows = append(rows, row{name: name, a: a})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].a.TotalNS != rows[j].a.TotalNS {
			return rows[i].a.TotalNS > rows[j].a.TotalNS
		}
		if rows[i].a.Calls != rows[j].a.Calls {
			return rows[i].a.Calls > rows[j].a.Calls
		}
		return rows[i].name < rows[j].name
	})
	for _, r := range rows {
		fmt.Fprintf(b, "  - %s: calls=%d total=%dus max=%dus\n",
			r.name, r.a.Calls, microseconds(r.a.TotalNS), microseconds(r.a.MaxNS))
	}
}

func microseconds(ns int64) int64 {
	if ns <= 0 {
		return 0
	}
	return (ns + 500) / 1000
}

// WriteAtomic writes data through a temporary file and rename.
func WriteAtomic(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".rpath-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}

// WriteReports writes the three primary report files.
func (s *Store) WriteReports(jsonPath, foldedPath, summaryPath string) error {
	tree, err := json.MarshalIndent(s.Tree(), "", "  ")
	if err != nil {
		return err
	}
	tree = append(tree, '\n')
	if err := WriteAtomic(jsonPath, tree, 0o644); err != nil {
		return err
	}
	if err := WriteAtomic(foldedPath, []byte(s.Folded()), 0o644); err != nil {
		return err
	}
	return WriteAtomic(summaryPath, []byte(s.Summary()), 0o644)
}
