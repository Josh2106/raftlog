package sim

import (
	"testing"
	"time"

	"github.com/Josh2106/raftlog/raft"
)

// TestFigure8Scripted reproduces the scenario of Figure 8 in the Raft paper
// step by step, using partitions, crashes and a message filter:
//
//	(a) L1 (term T) replicates entry X to one follower P only.
//	(b) L2 is elected in term T' > T by the other three servers but its
//	    entries (no-op, Y) reach nobody; then L2 crashes.
//	(c) L1 or P becomes leader L3 in term T'' and replicates X to a third
//	    server A, so X is on a majority. Its own no-op is held back.
//	    Counting replicas would now "commit" X, an entry from an old term.
//	(d) L3 crashes; L2 restarts and wins an election with votes from A and
//	    B (its last log term T' beats their T) and overwrites X.
//
// With the §5.4.2 rule (only count replicas for current-term entries), X is
// never committed in (c) and (d) is harmless. If the rule is removed, X is
// applied in (c) and L2's election in (d) violates Leader Completeness,
// which the simulator detects.
func TestFigure8Scripted(t *testing.T) {
	cfg := defaultConfig(5, 8)
	cfg.MaxEntriesPerMsg = 1
	c := New(cfg)
	one(t, c, cmd(1), 5, true)

	// (a)
	l1 := checkOneLeader(t, c)
	rest := others(c, l1)
	p, g := rest[0], rest[1:]
	c.Partition([]raft.NodeID{l1, p}, g)
	xIndex, xTerm, err := c.Propose(l1, cmd(2))
	if err != nil {
		t.Fatal(err)
	}
	if !c.RunUntil(func() bool { return c.Node(p).RN.LastIndex() >= xIndex }, time.Second) {
		t.Fatal("X did not reach P")
	}

	// (b) Group g elects a leader whose appends are all dropped.
	inG := map[raft.NodeID]bool{g[0]: true, g[1]: true, g[2]: true}
	c.SetFilter(func(m raft.Message) (raft.Message, bool) { return m, !(m.Type == raft.MsgApp && inG[m.From]) })
	var l2 raft.NodeID
	if !c.RunUntil(func() bool {
		for _, id := range g {
			if c.Node(id).RN.SoftState().Role == raft.Leader {
				l2 = id
				return true
			}
		}
		return false
	}, 5*time.Second) {
		t.Fatal("no leader elected in majority partition")
	}
	if _, _, err := c.Propose(l2, cmd(3)); err != nil {
		t.Fatal(err)
	}
	c.RunFor(50 * time.Millisecond)
	c.Crash(l2)
	var a, b raft.NodeID
	for _, id := range g {
		if id != l2 {
			if a == raft.None {
				a = id
			} else {
				b = id
			}
		}
	}

	// (c) L1 or P becomes leader; of its entries only X (term xTerm) may
	// reach A, and no appends reach B.
	c.SetFilter(func(m raft.Message) (raft.Message, bool) {
		if m.Type != raft.MsgApp || (m.From != l1 && m.From != p) {
			return m, true
		}
		if m.To == b {
			return m, false
		}
		for i, e := range m.Entries {
			if e.Term != xTerm {
				m.Entries = m.Entries[:i]
				break
			}
		}
		return m, true
	})
	c.Partition([]raft.NodeID{l1, p, a, b})
	var l3 raft.NodeID
	if !c.RunUntil(func() bool {
		for _, id := range []raft.NodeID{l1, p} {
			if n := c.Node(id); n.RN.SoftState().Role == raft.Leader {
				l3 = id
			}
		}
		return l3 != raft.None && c.Node(a).RN.LastIndex() >= xIndex
	}, 5*time.Second) {
		t.Fatal("L3 was not elected or did not replicate X to A")
	}
	if got, _ := c.Node(a).RN.Term(xIndex); got != xTerm {
		t.Fatalf("A has term %d at X's index, want %d", got, xTerm)
	}
	c.RunFor(20 * time.Millisecond)
	if c.Node(l3).RN.Status().Commit >= xIndex {
		t.Fatalf("leader committed old-term entry %d by counting replicas (Figure 8 violation)", xIndex)
	}

	// (d)
	c.Crash(l3)
	c.SetFilter(nil)
	c.Restart(l2)
	c.Partition([]raft.NodeID{l2, a, b})
	if !c.RunUntil(func() bool { return c.Node(l2).RN.SoftState().Role == raft.Leader }, 5*time.Second) {
		t.Fatal("L2 did not regain leadership")
	}
	if got, _ := c.Node(l2).RN.Term(xIndex); got == xTerm {
		t.Fatal("expected L2 to hold a different entry at X's index")
	}

	// Everyone converges on L2's log.
	c.Heal()
	c.Restart(l3)
	one(t, c, cmd(4), 5, true)
	finish(t, c)
}
