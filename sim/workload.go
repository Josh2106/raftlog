package sim

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/Josh2106/raftlog/kv"
	"github.com/Josh2106/raftlog/lincheck"
	"github.com/Josh2106/raftlog/raft"
)

// KVInput is the input of a recorded KV operation.
type KVInput struct {
	Op    string // "get", "put", "delete"
	Key   string
	Value string
}

// KVOutput is the output of a recorded get.
type KVOutput struct {
	Value string
	Found bool
}

// WorkloadConfig configures simulated KV clients.
type WorkloadConfig struct {
	Clients int
	Keys    int
	// AttemptTimeout is how long a client waits on one server before
	// retrying elsewhere.
	AttemptTimeout time.Duration
	// ThinkTime is the maximum pause between a client's operations.
	ThinkTime time.Duration
	// StaleReads serves gets from the local state machine of whichever
	// server the client reaches, without ReadIndex. It is deliberately
	// unsafe and exists to show that the linearizability checker catches
	// stale reads.
	StaleReads bool
}

// Workload drives closed-loop KV clients against a Cluster and records a
// history for linearizability checking. Clients are outside any network
// partition (they can reach every running server), but servers they reach
// may be stale, deposed or crashed.
type Workload struct {
	c       *Cluster
	cfg     WorkloadConfig
	clients []*client
	clock   int64
	history []lincheck.Operation
	stopped bool

	writes map[raft.NodeID]map[uint64]*client // pending log entries by index
	reads  map[raft.NodeID]map[uint64]*client // pending ReadIndex by ctx
	ctx    uint64

	// Completed counts finished operations.
	Completed int
}

type client struct {
	id      int
	seq     uint64
	target  int // index into cluster.order
	attempt uint64
	op      *pendingOp
}

type pendingOp struct {
	in    KVInput
	call  int64
	term  uint64
	index uint64
	data  []byte
}

// NewWorkload attaches a workload to c. Call Start to begin issuing
// operations.
func NewWorkload(c *Cluster, cfg WorkloadConfig) *Workload {
	if cfg.AttemptTimeout == 0 {
		cfg.AttemptTimeout = 300 * time.Millisecond
	}
	if cfg.ThinkTime == 0 {
		cfg.ThinkTime = 5 * time.Millisecond
	}
	if cfg.Keys == 0 {
		cfg.Keys = 3
	}
	w := &Workload{
		c: c, cfg: cfg,
		writes: make(map[raft.NodeID]map[uint64]*client),
		reads:  make(map[raft.NodeID]map[uint64]*client),
	}
	c.onApply = w.onApply
	c.onRead = w.onRead
	c.onDropRead = w.onDropRead
	c.onCrash = func(n *Node) {
		delete(w.writes, n.ID)
		delete(w.reads, n.ID)
	}
	for i := 0; i < cfg.Clients; i++ {
		w.clients = append(w.clients, &client{id: i + 1, target: i % len(c.order)})
	}
	return w
}

// Start schedules every client's first operation.
func (w *Workload) Start() {
	for _, cl := range w.clients {
		cl := cl
		w.c.At(time.Duration(w.c.rng.Int63n(int64(w.cfg.ThinkTime)+1)), func() { w.next(cl) })
	}
}

// Stop prevents clients from starting new operations.
func (w *Workload) Stop() { w.stopped = true }

func (w *Workload) tick() int64 {
	w.clock++
	return w.clock
}

func (w *Workload) next(cl *client) {
	if w.stopped {
		return
	}
	r := w.c.rng
	key := fmt.Sprintf("k%d", r.Intn(w.cfg.Keys))
	var in KVInput
	switch x := r.Intn(10); {
	case x < 5:
		in = KVInput{Op: "get", Key: key}
	case x < 9:
		in = KVInput{Op: "put", Key: key, Value: fmt.Sprintf("c%d-%d", cl.id, cl.seq+1)}
	default:
		in = KVInput{Op: "delete", Key: key}
	}
	// Occasionally forget the cached leader and start at a random server,
	// as a client behind a load balancer would. This sends traffic to
	// deposed leaders that do not know it yet, the case linearizable
	// reads must handle.
	if r.Intn(4) == 0 {
		cl.target = r.Intn(len(w.c.order))
	}
	op := &pendingOp{in: in, call: w.tick()}
	if in.Op != "get" {
		cl.seq++
		kop := kv.OpPut
		if in.Op == "delete" {
			kop = kv.OpDelete
		}
		data, err := kv.Command{Op: kop, Key: in.Key, Value: in.Value, ClientID: uint64(cl.id), Seq: cl.seq}.Encode()
		if err != nil {
			w.c.violate("encode command: %v", err)
			return
		}
		op.data = data
	}
	cl.op = op
	w.try(cl)
}

// try sends the client's current operation to its target server.
func (w *Workload) try(cl *client) {
	cl.attempt++
	attempt := cl.attempt
	n := w.c.order[cl.target]
	retry := func(d time.Duration) {
		w.c.At(d, func() {
			if cl.attempt == attempt && cl.op != nil {
				w.try(cl)
			}
		})
	}
	if !n.Up {
		cl.target = (cl.target + 1) % len(w.c.order)
		retry(time.Millisecond)
		return
	}
	var err error
	if cl.op.in.Op == "get" && w.cfg.StaleReads {
		v, found := n.SM.Get(cl.op.in.Key)
		w.complete(cl, KVOutput{Value: v, Found: found})
		return
	}
	if cl.op.in.Op == "get" {
		w.ctx++
		ctx := w.ctx
		if err = n.RN.ReadIndex(ctx); err == nil {
			if w.reads[n.ID] == nil {
				w.reads[n.ID] = make(map[uint64]*client)
			}
			w.reads[n.ID][ctx] = cl
		}
	} else {
		var index, term uint64
		if index, term, err = n.RN.Propose(cl.op.data); err == nil {
			cl.op.index, cl.op.term = index, term
			if w.writes[n.ID] == nil {
				w.writes[n.ID] = make(map[uint64]*client)
			}
			w.writes[n.ID][index] = cl
		}
	}
	if err != nil {
		var nl *raft.NotLeaderError
		if errors.As(err, &nl) && nl.Leader != raft.None {
			cl.target = w.indexOf(nl.Leader)
		} else {
			cl.target = (cl.target + 1) % len(w.c.order)
		}
		retry(5 * time.Millisecond)
		return
	}
	w.c.processReady(n)
	// Give up on this server after a timeout and try the next one.
	w.c.At(w.cfg.AttemptTimeout, func() {
		if cl.attempt == attempt && cl.op != nil {
			cl.target = (cl.target + 1) % len(w.c.order)
			w.try(cl)
		}
	})
}

func (w *Workload) indexOf(id raft.NodeID) int {
	for i, n := range w.c.order {
		if n.ID == id {
			return i
		}
	}
	return 0
}

func (w *Workload) onApply(n *Node, e raft.Entry, _ any) {
	m := w.writes[n.ID]
	cl, ok := m[e.Index]
	if !ok {
		return
	}
	delete(m, e.Index)
	if cl.op == nil || cl.op.index != e.Index || w.c.order[cl.target].ID != n.ID {
		return // stale registration from an abandoned attempt
	}
	if e.Term != cl.op.term {
		// Our entry was overwritten by another leader; retry.
		cl.target = (cl.target + 1) % len(w.c.order)
		w.try(cl)
		return
	}
	w.complete(cl, nil)
}

func (w *Workload) onRead(n *Node, ctx uint64) {
	cl, ok := w.reads[n.ID][ctx]
	if !ok {
		return
	}
	delete(w.reads[n.ID], ctx)
	if cl.op == nil || cl.op.in.Op != "get" || w.c.order[cl.target].ID != n.ID {
		return
	}
	v, found := n.SM.Get(cl.op.in.Key)
	w.complete(cl, KVOutput{Value: v, Found: found})
}

func (w *Workload) onDropRead(n *Node, ctx uint64) {
	cl, ok := w.reads[n.ID][ctx]
	if !ok {
		return
	}
	delete(w.reads[n.ID], ctx)
	if cl.op != nil {
		attempt := cl.attempt
		w.c.At(time.Millisecond, func() {
			if cl.attempt == attempt && cl.op != nil {
				cl.target = (cl.target + 1) % len(w.c.order)
				w.try(cl)
			}
		})
	}
}

func (w *Workload) complete(cl *client, out any) {
	op := cl.op
	cl.op = nil
	cl.attempt++ // invalidate timers
	w.history = append(w.history, lincheck.Operation{
		ClientID: cl.id, Input: op.in, Output: out, Call: op.call, Return: w.tick(),
	})
	w.Completed++
	w.c.At(time.Duration(w.c.rng.Int63n(int64(w.cfg.ThinkTime)+1)), func() { w.next(cl) })
}

// History returns the recorded history. Writes still in flight are included
// with an unknown outcome (Return = MaxInt64); reads in flight are omitted
// because they constrain nothing.
func (w *Workload) History() []lincheck.Operation {
	h := append([]lincheck.Operation(nil), w.history...)
	for _, cl := range w.clients {
		if cl.op != nil && cl.op.in.Op != "get" {
			h = append(h, lincheck.Operation{ClientID: cl.id, Input: cl.op.in, Call: cl.op.call, Return: math.MaxInt64})
		}
	}
	return h
}

// KVModel is the sequential specification of the store, partitioned by key.
var KVModel = lincheck.Model{
	Partition: func(h []lincheck.Operation) [][]lincheck.Operation {
		byKey := map[string][]lincheck.Operation{}
		var keys []string
		for _, op := range h {
			k := op.Input.(KVInput).Key
			if _, ok := byKey[k]; !ok {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		out := make([][]lincheck.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() any { return KVOutput{} },
	Step: func(state, input, output any) (bool, any) {
		s := state.(KVOutput)
		in := input.(KVInput)
		switch in.Op {
		case "put":
			return true, KVOutput{Value: in.Value, Found: true}
		case "delete":
			return true, KVOutput{}
		default:
			return output.(KVOutput) == s, s
		}
	},
	Key: func(state any) string {
		s := state.(KVOutput)
		if !s.Found {
			return "-"
		}
		return "+" + s.Value
	},
}
