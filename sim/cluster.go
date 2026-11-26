// Package sim is a deterministic simulator for package raft.
//
// A Cluster runs N RawNodes in a single goroutine against a virtual clock and
// a simulated network that can delay, drop, duplicate and reorder messages,
// partition and heal, and crash and restart nodes (restarted nodes recover
// from their MemoryStorage, which models a disk that survives the crash).
// Every random choice is drawn from one seeded RNG, so a failing seed
// reproduces exactly.
//
// While it runs, the cluster continuously checks Raft's safety properties
// (paper Figure 3): Election Safety, Leader Completeness and State Machine
// Safety are checked on every Ready; Log Matching is checked by
// CheckLogMatching. Violations are recorded and reported by Err.
package sim

import (
	"container/heap"
	"errors"
	"fmt"
	"hash/fnv"
	"math/rand"
	"time"

	"github.com/Josh2106/raftlog/kv"
	"github.com/Josh2106/raftlog/raft"
)

// Config configures a simulated cluster.
type Config struct {
	Nodes             int
	Seed              int64
	TickInterval      time.Duration // virtual time per tick; default 10ms
	ElectionTick      int           // default 10
	HeartbeatTick     int           // default 1
	PreVote           bool
	CheckQuorum       bool
	SnapshotThreshold uint64 // 0 disables snapshots
	MaxEntriesPerMsg  int
	Network           NetworkConfig
	// Trace records a hash of every delivered message, for determinism
	// tests.
	Trace bool
}

// Stats counts network activity.
type Stats struct {
	Sent, Dropped, Delivered uint64
	// SnapshotsSent counts InstallSnapshot messages.
	SnapshotsSent uint64
}

// Node is one simulated server.
type Node struct {
	ID      raft.NodeID
	Storage *raft.MemoryStorage
	RN      *raft.RawNode // nil while crashed
	SM      *kv.Store
	Up      bool

	epoch       uint64
	lastApplied uint64
	readWaits   []raft.ReadState
}

// Cluster is a simulated Raft cluster. It is not safe for concurrent use.
type Cluster struct {
	cfg    Config
	rng    *rand.Rand
	now    time.Duration
	seq    uint64
	events eventQueue
	net    NetworkConfig
	group  map[raft.NodeID]int
	filter func(raft.Message) (raft.Message, bool)
	nodes  map[raft.NodeID]*Node
	order  []*Node // ascending ID, for deterministic iteration

	// Stats counts network activity.
	Stats Stats

	// Invariant state.
	leaders    map[uint64]raft.NodeID // term -> leader
	committed  map[uint64]raft.Entry  // index -> first entry applied there
	maxApplied uint64
	violations []string

	// Hooks used by the KV workload.
	onApply     func(n *Node, e raft.Entry, res any)
	onRead      func(n *Node, ctx uint64)
	onDropRead  func(n *Node, ctx uint64)
	onCrash     func(n *Node)
	traceHash   uint64
	traceHasher func(string)
}

// New creates a cluster of cfg.Nodes founding members, all bootstrapped with
// the same configuration, and starts them.
func New(cfg Config) *Cluster {
	if cfg.TickInterval == 0 {
		cfg.TickInterval = 10 * time.Millisecond
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = 10
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = 1
	}
	if cfg.Network == (NetworkConfig{}) {
		cfg.Network = Reliable()
	}
	c := &Cluster{
		cfg:       cfg,
		rng:       rand.New(rand.NewSource(cfg.Seed)),
		net:       cfg.Network,
		group:     make(map[raft.NodeID]int),
		nodes:     make(map[raft.NodeID]*Node),
		leaders:   make(map[uint64]raft.NodeID),
		committed: make(map[uint64]raft.Entry),
	}
	if cfg.Trace {
		h := fnv.New64a()
		c.traceHasher = func(s string) {
			h.Write([]byte(s))
			c.traceHash = h.Sum64()
		}
	}
	var members raft.Membership
	for i := 1; i <= cfg.Nodes; i++ {
		members = append(members, raft.Member{ID: raft.NodeID(i), Addr: fmt.Sprintf("sim-%d", i)})
	}
	for _, m := range members {
		st := raft.NewMemoryStorage()
		if err := raft.Bootstrap(st, members); err != nil {
			c.violate("bootstrap node %d: %v", m.ID, err)
		}
		c.addNode(m.ID, st)
	}
	return c
}

func (c *Cluster) addNode(id raft.NodeID, st *raft.MemoryStorage) *Node {
	n := &Node{ID: id, Storage: st}
	c.nodes[id] = n
	c.order = append(c.order, n)
	for i := len(c.order) - 1; i > 0 && c.order[i].ID < c.order[i-1].ID; i-- {
		c.order[i], c.order[i-1] = c.order[i-1], c.order[i]
	}
	c.group[id] = 0
	c.start(n)
	return n
}

// AddNode creates and starts a new, empty server that is not yet a member.
// Make it one with ProposeConfChange on the leader.
func (c *Cluster) AddNode(id raft.NodeID) *Node {
	return c.addNode(id, raft.NewMemoryStorage())
}

func (c *Cluster) start(n *Node) {
	rn, err := raft.NewRawNode(raft.Config{
		ID:               n.ID,
		Storage:          n.Storage,
		ElectionTick:     c.cfg.ElectionTick,
		HeartbeatTick:    c.cfg.HeartbeatTick,
		PreVote:          c.cfg.PreVote,
		CheckQuorum:      c.cfg.CheckQuorum,
		MaxEntriesPerMsg: c.cfg.MaxEntriesPerMsg,
		Seed:             c.rng.Int63() | 1,
	})
	if err != nil {
		c.violate("start node %d: %v", n.ID, err)
		return
	}
	n.RN, n.SM, n.Up = rn, kv.NewStore(), true
	n.epoch++
	n.lastApplied = 0
	n.readWaits = nil
	// Random phase so nodes do not tick in lockstep.
	phase := time.Duration(c.rng.Int63n(int64(c.cfg.TickInterval)))
	c.schedule(&event{at: c.now + phase, kind: evTick, node: n.ID, epoch: n.epoch})
	c.processReady(n)
}

// Crash stops a node. Its MemoryStorage (the "disk") is kept; its volatile
// state, including the state machine, is lost.
func (c *Cluster) Crash(id raft.NodeID) {
	n := c.nodes[id]
	if n == nil || !n.Up {
		return
	}
	n.Up, n.RN, n.SM = false, nil, nil
	if c.onCrash != nil {
		c.onCrash(n)
	}
}

// Restart recovers a crashed node from its storage.
func (c *Cluster) Restart(id raft.NodeID) {
	n := c.nodes[id]
	if n == nil || n.Up {
		return
	}
	c.start(n)
}

// Node returns the node with the given ID.
func (c *Cluster) Node(id raft.NodeID) *Node { return c.nodes[id] }

// Nodes returns all nodes in ascending ID order.
func (c *Cluster) Nodes() []*Node { return c.order }

// Now returns the current virtual time.
func (c *Cluster) Now() time.Duration { return c.now }

// Rand exposes the cluster's RNG so tests draw from the same seeded stream.
func (c *Cluster) Rand() *rand.Rand { return c.rng }

// TraceHash returns a hash of all delivered messages (Config.Trace).
func (c *Cluster) TraceHash() uint64 { return c.traceHash }

// RunFor advances virtual time by d, processing all events due.
func (c *Cluster) RunFor(d time.Duration) {
	end := c.now + d
	for len(c.events) > 0 && c.events[0].at <= end {
		e := heap.Pop(&c.events).(*event)
		c.now = e.at
		c.dispatch(e)
	}
	c.now = end
}

// RunUntil advances time until cond holds (checked every millisecond of
// virtual time) or max elapses. It reports whether cond held.
func (c *Cluster) RunUntil(cond func() bool, max time.Duration) bool {
	deadline := c.now + max
	for c.now < deadline {
		if cond() {
			return true
		}
		c.RunFor(time.Millisecond)
	}
	return cond()
}

func (c *Cluster) dispatch(e *event) {
	switch e.kind {
	case evTick:
		n := c.nodes[e.node]
		if !n.Up || n.epoch != e.epoch {
			return // tick belongs to a crashed incarnation
		}
		c.schedule(&event{at: c.now + c.cfg.TickInterval, kind: evTick, node: n.ID, epoch: n.epoch})
		if err := n.RN.Tick(); err != nil {
			c.violate("node %d tick: %v", n.ID, err)
		}
		c.processReady(n)
	case evDeliver:
		n := c.nodes[e.node]
		if n == nil || !n.Up || !c.connected(e.msg.From, e.msg.To) {
			c.Stats.Dropped++
			return
		}
		c.Stats.Delivered++
		if c.traceHasher != nil {
			c.traceHasher(fmt.Sprintf("%d %s|", c.now, e.msg))
		}
		if err := n.RN.Step(e.msg); err != nil {
			c.violate("node %d step %s: %v", n.ID, e.msg, err)
		}
		c.processReady(n)
	case evClient:
		e.fn()
	}
}

// processReady handles a node's output: apply, send, and check invariants.
func (c *Cluster) processReady(n *Node) {
	if !n.Up || !n.RN.HasReady() {
		return
	}
	rd, err := n.RN.Ready()
	if err != nil {
		c.violate("node %d ready: %v", n.ID, err)
		return
	}
	if rd.SoftState.Role == raft.Leader {
		c.checkLeader(n, rd.SoftState.Term)
	}
	if rd.Snapshot != nil {
		if err := n.SM.Restore(rd.Snapshot.Data); err != nil {
			c.violate("node %d restore: %v", n.ID, err)
		}
		if rd.Snapshot.Meta.Index < n.lastApplied {
			c.violate("node %d: snapshot %d older than applied %d", n.ID, rd.Snapshot.Meta.Index, n.lastApplied)
		}
		n.lastApplied = rd.Snapshot.Meta.Index
	}
	for _, e := range rd.CommittedEntries {
		if e.Index != n.lastApplied+1 {
			c.violate("node %d: applied %d after %d (gap)", n.ID, e.Index, n.lastApplied)
		}
		var res any
		if e.Type == raft.EntryNormal {
			res = n.SM.Apply(e)
		}
		n.lastApplied = e.Index
		c.checkApplied(n, e)
		if c.onApply != nil {
			c.onApply(n, e, res)
		}
	}
	for _, m := range rd.Messages {
		c.send(m)
	}
	for _, ctx := range rd.DroppedReads {
		if c.onDropRead != nil {
			c.onDropRead(n, ctx)
		}
	}
	n.readWaits = append(n.readWaits, rd.ReadStates...)
	kept := n.readWaits[:0]
	for _, rs := range n.readWaits {
		if rs.Index <= n.lastApplied {
			if c.onRead != nil {
				c.onRead(n, rs.Ctx)
			}
		} else {
			kept = append(kept, rs)
		}
	}
	n.readWaits = kept
	if t := c.cfg.SnapshotThreshold; t > 0 && n.lastApplied >= n.RN.SnapshotIndex()+t {
		data, err := n.SM.Snapshot()
		if err != nil {
			c.violate("node %d snapshot: %v", n.ID, err)
			return
		}
		if err := n.RN.Compact(n.lastApplied, data); err != nil {
			c.violate("node %d compact: %v", n.ID, err)
		}
	}
}

// LastApplied returns the index of the last entry the node applied.
func (n *Node) LastApplied() uint64 { return n.lastApplied }

// Leader returns the leader with the highest term among running nodes, if
// any.
func (c *Cluster) Leader() (raft.NodeID, bool) {
	var best *Node
	for _, n := range c.order {
		if n.Up && n.RN.SoftState().Role == raft.Leader {
			if best == nil || n.RN.SoftState().Term > best.RN.SoftState().Term {
				best = n
			}
		}
	}
	if best == nil {
		return raft.None, false
	}
	return best.ID, true
}

// Leaders returns every running node that believes it is leader.
func (c *Cluster) Leaders() []raft.NodeID {
	var ids []raft.NodeID
	for _, n := range c.order {
		if n.Up && n.RN.SoftState().Role == raft.Leader {
			ids = append(ids, n.ID)
		}
	}
	return ids
}

// Propose submits data on node id (which must be leader).
func (c *Cluster) Propose(id raft.NodeID, data []byte) (index, term uint64, err error) {
	n := c.nodes[id]
	if n == nil || !n.Up {
		return 0, 0, errors.New("sim: node down")
	}
	index, term, err = n.RN.Propose(data)
	c.processReady(n)
	return index, term, err
}

// ProposeConfChange submits a membership change on node id.
func (c *Cluster) ProposeConfChange(id raft.NodeID, cc raft.ConfChange) (index, term uint64, err error) {
	n := c.nodes[id]
	if n == nil || !n.Up {
		return 0, 0, errors.New("sim: node down")
	}
	index, term, err = n.RN.ProposeConfChange(cc)
	c.processReady(n)
	return index, term, err
}

// NCommitted returns how many running nodes have applied index, and the
// entry committed there.
func (c *Cluster) NCommitted(index uint64) (int, raft.Entry) {
	count := 0
	for _, n := range c.order {
		if n.Up && n.lastApplied >= index {
			count++
		}
	}
	return count, c.committed[index]
}

// MaxApplied returns the highest index applied by any node.
func (c *Cluster) MaxApplied() uint64 { return c.maxApplied }

// One submits data and waits until at least expected nodes have applied it,
// modelled on the MIT 6.5840 tester's one(). It tries each running node in
// turn until one accepts the proposal as leader. If retry is false it gives
// up after the first accepted attempt fails to commit. It returns the index
// the data committed at.
func (c *Cluster) One(data []byte, expected int, retry bool) (uint64, error) {
	deadline := c.now + 10*time.Second
	start := 0
	for c.now < deadline {
		index := uint64(0)
		for i := 0; i < len(c.order); i++ {
			n := c.order[(start+i)%len(c.order)]
			if !n.Up {
				continue
			}
			if idx, _, err := c.Propose(n.ID, data); err == nil {
				index = idx
				start = (start + i) % len(c.order)
				break
			}
		}
		if index == 0 {
			c.RunFor(50 * time.Millisecond)
			continue
		}
		ok := c.RunUntil(func() bool {
			cnt, e := c.NCommitted(index)
			return cnt >= expected && string(e.Data) == string(data)
		}, 2*time.Second)
		if ok {
			return index, nil
		}
		if !retry {
			return 0, fmt.Errorf("sim: one(%q) failed to reach agreement", data)
		}
		start++
	}
	return 0, fmt.Errorf("sim: one(%q) failed to reach agreement within 10s", data)
}

// Err returns all invariant violations observed so far, or nil.
func (c *Cluster) Err() error {
	if len(c.violations) == 0 {
		return nil
	}
	msg := fmt.Sprintf("%d invariant violation(s):", len(c.violations))
	for i, v := range c.violations {
		if i == 10 {
			msg += "\n  ..."
			break
		}
		msg += "\n  " + v
	}
	return errors.New(msg)
}

func (c *Cluster) violate(format string, args ...any) {
	c.violations = append(c.violations, fmt.Sprintf("t=%v ", c.now)+fmt.Sprintf(format, args...))
}
