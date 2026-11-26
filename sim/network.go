package sim

import (
	"container/heap"
	"time"

	"github.com/Josh2106/raftlog/raft"
)

// NetworkConfig controls the simulated network. All randomness is drawn from
// the cluster's seeded RNG.
type NetworkConfig struct {
	// MinLatency and MaxLatency bound the uniformly distributed one-way
	// delay of each message. Different delays reorder messages.
	MinLatency, MaxLatency time.Duration
	// DropRate is the probability a message is silently lost.
	DropRate float64
	// DupRate is the probability a message is delivered twice.
	DupRate float64
	// LongDelayRate is the probability a message is held for a long
	// random time up to LongDelay (severe reordering, as in the MIT
	// 6.5840 "unreliable" network).
	LongDelayRate float64
	LongDelay     time.Duration
}

// Reliable returns a network with small latencies and no faults.
func Reliable() NetworkConfig {
	return NetworkConfig{MinLatency: time.Millisecond, MaxLatency: 5 * time.Millisecond}
}

// Unreliable returns a network that drops, duplicates and badly reorders
// messages.
func Unreliable() NetworkConfig {
	return NetworkConfig{
		MinLatency: time.Millisecond, MaxLatency: 20 * time.Millisecond,
		DropRate: 0.1, DupRate: 0.05,
		LongDelayRate: 0.05, LongDelay: 500 * time.Millisecond,
	}
}

type eventKind uint8

const (
	evTick eventKind = iota
	evDeliver
	evClient
)

type event struct {
	at    time.Duration
	seq   uint64 // FIFO tie-breaker, keeps the order deterministic
	kind  eventKind
	node  raft.NodeID
	epoch uint64 // node incarnation for ticks
	msg   raft.Message
	fn    func()
}

type eventQueue []*event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(*event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	old[len(old)-1] = nil
	*q = old[:len(old)-1]
	return e
}

func (c *Cluster) schedule(e *event) {
	c.seq++
	e.seq = c.seq
	heap.Push(&c.events, e)
}

// At schedules fn to run at virtual time now+d.
func (c *Cluster) At(d time.Duration, fn func()) {
	c.schedule(&event{at: c.now + d, kind: evClient, fn: fn})
}

func (c *Cluster) latency() time.Duration {
	n := c.net
	if n.LongDelayRate > 0 && c.rng.Float64() < n.LongDelayRate {
		return time.Duration(c.rng.Int63n(int64(n.LongDelay) + 1))
	}
	d := n.MinLatency
	if span := n.MaxLatency - n.MinLatency; span > 0 {
		d += time.Duration(c.rng.Int63n(int64(span) + 1))
	}
	return d
}

// connected reports whether a and b are in the same partition.
func (c *Cluster) connected(a, b raft.NodeID) bool {
	return c.group[a] == c.group[b]
}

func (c *Cluster) send(m raft.Message) {
	c.Stats.Sent++
	if m.Type == raft.MsgSnap {
		c.Stats.SnapshotsSent++
	}
	if c.filter != nil {
		var ok bool
		if m, ok = c.filter(m); !ok {
			c.Stats.Dropped++
			return
		}
	}
	if !c.connected(m.From, m.To) {
		c.Stats.Dropped++
		return
	}
	if c.net.DropRate > 0 && c.rng.Float64() < c.net.DropRate {
		c.Stats.Dropped++
		return
	}
	copies := 1
	if c.net.DupRate > 0 && c.rng.Float64() < c.net.DupRate {
		copies = 2
	}
	for i := 0; i < copies; i++ {
		c.schedule(&event{at: c.now + c.latency(), kind: evDeliver, node: m.To, msg: m})
	}
}

// Partition splits the cluster: each argument is a group of nodes that can
// talk to each other. Nodes not mentioned are isolated individually.
func (c *Cluster) Partition(groups ...[]raft.NodeID) {
	next := 1
	for _, n := range c.order {
		c.group[n.ID] = -int(n.ID) // isolated by default
	}
	for _, g := range groups {
		for _, id := range g {
			c.group[id] = next
		}
		next++
	}
}

// Isolate disconnects one node from everyone else.
func (c *Cluster) Isolate(id raft.NodeID) { c.group[id] = -int(id) }

// Heal reconnects every node.
func (c *Cluster) Heal() {
	for id := range c.group {
		c.group[id] = 0
	}
}

// SetFilter installs a function that sees every sent message and may drop
// it (ok=false) or rewrite it, e.g. to deliver only a prefix of a MsgApp's
// entries, which is indistinguishable from the leader having sent a smaller
// batch. Nil removes the filter. Scripted tests use it to construct precise
// interleavings.
func (c *Cluster) SetFilter(f func(m raft.Message) (raft.Message, bool)) { c.filter = f }

// SetNetwork changes the network fault model.
func (c *Cluster) SetNetwork(n NetworkConfig) { c.net = n }
