package sim

import (
	"bytes"

	"github.com/Josh2106/raftlog/raft"
)

// checkLeader enforces Election Safety (at most one leader per term) and,
// the first time a leader is seen for a term, Leader Completeness (its log
// contains every entry any node has applied, i.e. every entry known to be
// committed).
func (c *Cluster) checkLeader(n *Node, term uint64) {
	if prev, ok := c.leaders[term]; ok {
		if prev != n.ID {
			c.violate("election safety: nodes %d and %d both leader in term %d", prev, n.ID, term)
		}
		return
	}
	c.leaders[term] = n.ID
	for i := n.RN.SnapshotIndex() + 1; i <= c.maxApplied; i++ {
		want, ok := c.committed[i]
		if !ok {
			continue
		}
		got, ok := n.RN.Term(i)
		if !ok || got != want.Term {
			c.violate("leader completeness: leader %d (term %d) lacks committed entry %d/t%d (has t%d, ok=%v)",
				n.ID, term, i, want.Term, got, ok)
			return
		}
	}
}

// checkApplied enforces State Machine Safety: no two servers apply different
// entries at the same index.
func (c *Cluster) checkApplied(n *Node, e raft.Entry) {
	prev, ok := c.committed[e.Index]
	if !ok {
		c.committed[e.Index] = e
		if e.Index > c.maxApplied {
			c.maxApplied = e.Index
		}
		return
	}
	if prev.Term != e.Term || prev.Type != e.Type || !bytes.Equal(prev.Data, e.Data) {
		c.violate("state machine safety: node %d applied %d/t%d %q, previously %d/t%d %q",
			n.ID, e.Index, e.Term, e.Data, prev.Index, prev.Term, prev.Data)
	}
}

// CheckLogMatching verifies the Log Matching property across all running
// nodes: if two logs contain an entry with the same index and term, the
// logs are identical in all entries up through that index. It returns the
// number of violations found (also recorded for Err).
func (c *Cluster) CheckLogMatching() int {
	found := 0
	type logView struct {
		id      raft.NodeID
		first   uint64
		entries []raft.Entry
	}
	var views []logView
	for _, n := range c.order {
		ents := n.Storage.Entries()
		if len(ents) == 0 {
			continue
		}
		views = append(views, logView{id: n.ID, first: ents[0].Index, entries: ents})
	}
	for i := 0; i < len(views); i++ {
		for j := i + 1; j < len(views); j++ {
			a, b := views[i], views[j]
			lo := max(a.first, b.first)
			hi := min(a.first+uint64(len(a.entries)), b.first+uint64(len(b.entries))) // exclusive
			// Find the highest index where terms agree; everything at or
			// below it (in the overlapping range) must be identical.
			agree := uint64(0)
			for k := hi; k > lo; k-- {
				if a.entries[k-1-a.first].Term == b.entries[k-1-b.first].Term {
					agree = k - 1
					break
				}
			}
			for k := lo; agree > 0 && k <= agree; k++ {
				ea, eb := a.entries[k-a.first], b.entries[k-b.first]
				if ea.Term != eb.Term || !bytes.Equal(ea.Data, eb.Data) || ea.Type != eb.Type {
					c.violate("log matching: nodes %d and %d agree at %d but differ at %d", a.id, b.id, agree, k)
					found++
					break
				}
			}
		}
	}
	return found
}
