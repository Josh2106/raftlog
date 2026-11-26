// Package lincheck checks whether a concurrent history of operations is
// linearizable with respect to a sequential model.
//
// The algorithm is the Wing & Gong linearizability search with the
// memoization improvement of Lowe ("Testing for linearizability",
// Concurrency and Computation: Practice and Experience, 2017), applied
// independently to each partition of the history (P-compositionality,
// Horn & Kroening 2015). This is the same approach used by Anish Athalye's
// Porcupine checker (github.com/anishathalye/porcupine), which inspired the
// API; this package is an independent, simplified implementation.
package lincheck

import (
	"sort"
	"strconv"
	"strings"
	"time"
)

// Operation is one completed (or possibly-completed) client operation.
// Call and Return are timestamps from a single totally ordered clock. An
// operation whose outcome is unknown (e.g. a write that timed out) should
// have Return set to math.MaxInt64: it may take effect at any point after
// Call, or never observably.
type Operation struct {
	ClientID int
	Input    any
	Output   any
	Call     int64
	Return   int64
}

// Model is a sequential specification.
type Model struct {
	// Partition optionally splits a history into independent
	// sub-histories (e.g. per key). Nil means no partitioning.
	Partition func(history []Operation) [][]Operation
	// Init returns the initial state.
	Init func() any
	// Step applies input to state and reports whether output is a legal
	// result, along with the new state. It must not mutate state.
	Step func(state, input, output any) (bool, any)
	// Key returns a canonical string for a state, used to memoize
	// visited (linearized-set, state) configurations.
	Key func(state any) string
}

// Result of a check.
type Result int

const (
	// Ok means the history is linearizable.
	Ok Result = iota
	// Illegal means no linearization exists.
	Illegal
	// Unknown means the check timed out.
	Unknown
)

func (r Result) String() string {
	switch r {
	case Ok:
		return "Ok"
	case Illegal:
		return "Illegal"
	default:
		return "Unknown"
	}
}

// Check reports whether history is linearizable under m. A timeout of zero
// means no limit.
func Check(m Model, history []Operation, timeout time.Duration) Result {
	parts := [][]Operation{history}
	if m.Partition != nil {
		parts = m.Partition(history)
	}
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	result := Ok
	for _, p := range parts {
		switch checkPartition(m, p, deadline) {
		case Illegal:
			return Illegal
		case Unknown:
			result = Unknown
		}
	}
	return result
}

type node struct {
	op     *Operation
	id     int
	isCall bool
	match  *node // for a call: its return node
	prev   *node
	next   *node
}

// buildList returns a doubly linked list of call and return events in time
// order, headed by a sentinel.
func buildList(ops []Operation) *node {
	type ev struct {
		t      int64
		isCall bool
		id     int
	}
	evs := make([]ev, 0, 2*len(ops))
	for i, op := range ops {
		evs = append(evs, ev{op.Call, true, i}, ev{op.Return, false, i})
	}
	sort.SliceStable(evs, func(i, j int) bool {
		if evs[i].t != evs[j].t {
			return evs[i].t < evs[j].t
		}
		// At equal times, calls first: the more permissive choice.
		return evs[i].isCall && !evs[j].isCall
	})
	head := &node{}
	tail := head
	calls := make([]*node, len(ops))
	returns := make([]*node, len(ops))
	for _, e := range evs {
		n := &node{op: &ops[e.id], id: e.id, isCall: e.isCall, prev: tail}
		tail.next = n
		tail = n
		if e.isCall {
			calls[e.id] = n
		} else {
			returns[e.id] = n
		}
	}
	for i := range ops {
		calls[i].match = returns[i]
	}
	return head
}

func lift(n *node) {
	n.prev.next = n.next
	n.next.prev = n.prev // a call is always followed by its return
	r := n.match
	r.prev.next = r.next
	if r.next != nil {
		r.next.prev = r.prev
	}
}

func unlift(n *node) {
	r := n.match
	r.prev.next = r
	if r.next != nil {
		r.next.prev = r
	}
	n.prev.next = n
	n.next.prev = n
}

type bitset []uint64

func (b bitset) key() string {
	var sb strings.Builder
	for _, w := range b {
		sb.WriteString(strconv.FormatUint(w, 36))
		sb.WriteByte('.')
	}
	return sb.String()
}

func checkPartition(m Model, ops []Operation, deadline time.Time) Result {
	if len(ops) == 0 {
		return Ok
	}
	head := buildList(ops)
	type frame struct {
		n     *node
		state any
	}
	var stack []frame
	linearized := make(bitset, (len(ops)+63)/64)
	cache := make(map[string]struct{})
	state := m.Init()
	entry := head.next
	steps := 0
	for head.next != nil {
		if steps++; steps&1023 == 0 && !deadline.IsZero() && time.Now().After(deadline) {
			return Unknown
		}
		if entry.isCall {
			ok, next := m.Step(state, entry.op.Input, entry.op.Output)
			if ok {
				linearized[entry.id/64] |= 1 << (entry.id % 64)
				k := linearized.key() + "|" + m.Key(next)
				if _, seen := cache[k]; !seen {
					cache[k] = struct{}{}
					stack = append(stack, frame{entry, state})
					state = next
					lift(entry)
					entry = head.next
					continue
				}
				linearized[entry.id/64] &^= 1 << (entry.id % 64)
			}
			entry = entry.next
			continue
		}
		// Reached the return of an operation that has not been
		// linearized: undo the most recent choice.
		if len(stack) == 0 {
			return Illegal
		}
		f := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = f.state
		linearized[f.n.id/64] &^= 1 << (f.n.id % 64)
		unlift(f.n)
		entry = f.n.next
	}
	return Ok
}
