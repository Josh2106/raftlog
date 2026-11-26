package raft

import (
	"errors"
	"testing"
)

// testNet is a minimal manual network of RawNodes for white-box tests.
// Messages are queued and delivered only when the test says so.
type testNet struct {
	t     *testing.T
	nodes map[NodeID]*RawNode
	store map[NodeID]*MemoryStorage
	queue []Message
	reads []ReadState
	drop  func(Message) bool
}

func newTestNet(t *testing.T, n int, logs map[NodeID][]Entry, terms map[NodeID]uint64) *testNet {
	t.Helper()
	tn := &testNet{t: t, nodes: map[NodeID]*RawNode{}, store: map[NodeID]*MemoryStorage{}}
	var members Membership
	for i := 1; i <= n; i++ {
		members = append(members, Member{ID: NodeID(i), Addr: "x"})
	}
	for i := 1; i <= n; i++ {
		id := NodeID(i)
		s := NewMemoryStorage()
		if err := Bootstrap(s, members); err != nil {
			t.Fatal(err)
		}
		if extra := logs[id]; len(extra) > 0 {
			if err := s.Save(&HardState{Term: max(terms[id], 1)}, extra); err != nil {
				t.Fatal(err)
			}
		}
		rn, err := NewRawNode(Config{ID: id, Storage: s, Seed: int64(i), ElectionTick: 10, HeartbeatTick: 1})
		if err != nil {
			t.Fatal(err)
		}
		tn.nodes[id], tn.store[id] = rn, s
		tn.collect(id)
	}
	return tn
}

// collect drains a node's Ready into the queue.
func (tn *testNet) collect(id NodeID) Ready {
	rd, err := tn.nodes[id].Ready()
	if err != nil {
		tn.t.Fatal(err)
	}
	tn.queue = append(tn.queue, rd.Messages...)
	tn.reads = append(tn.reads, rd.ReadStates...)
	return rd
}

// deliverAll delivers queued messages until the network is quiet.
func (tn *testNet) deliverAll() {
	for i := 0; len(tn.queue) > 0 && i < 10000; i++ {
		m := tn.queue[0]
		tn.queue = tn.queue[1:]
		if tn.drop != nil && tn.drop(m) {
			continue
		}
		if err := tn.nodes[m.To].Step(m); err != nil {
			tn.t.Fatal(err)
		}
		tn.collect(m.To)
	}
}

func (tn *testNet) campaign(id NodeID) {
	tn.nodes[id].campaign(false)
	tn.collect(id)
	tn.deliverAll()
}

func TestElectionAndReplication(t *testing.T) {
	tn := newTestNet(t, 3, nil, nil)
	tn.campaign(1)
	if tn.nodes[1].role != Leader {
		t.Fatalf("node 1 role = %v", tn.nodes[1].role)
	}
	idx, _, err := tn.nodes[1].Propose([]byte("a"))
	if err != nil {
		t.Fatal(err)
	}
	tn.collect(1)
	tn.deliverAll()
	for id, rn := range tn.nodes {
		if rn.log.lastIndex() < idx {
			t.Fatalf("node %d missing entry %d", id, idx)
		}
	}
	if tn.nodes[1].log.commit != idx {
		t.Fatalf("leader commit = %d, want %d", tn.nodes[1].log.commit, idx)
	}
}

func TestVoteIsPersistedBeforeResponse(t *testing.T) {
	tn := newTestNet(t, 3, nil, nil)
	tn.nodes[1].campaign(false)
	tn.collect(1)
	var req Message
	for _, m := range tn.queue {
		if m.To == 2 && m.Type == MsgVote {
			req = m
		}
	}
	if err := tn.nodes[2].Step(req); err != nil {
		t.Fatal(err)
	}
	rd := tn.collect(2)
	if len(rd.Messages) != 1 || rd.Messages[0].Reject {
		t.Fatalf("expected a granted vote, got %+v", rd.Messages)
	}
	st, _ := tn.store[2].InitialState()
	if st.HardState.Vote != 1 || st.HardState.Term != req.Term {
		t.Fatalf("vote not durable when response released: %+v", st.HardState)
	}
}

func TestOneVotePerTerm(t *testing.T) {
	tn := newTestNet(t, 3, nil, nil)
	rn := tn.nodes[3]
	term := rn.term + 1
	_ = rn.Step(Message{Type: MsgVote, From: 1, To: 3, Term: term, LastLogIndex: 1, LastLogTerm: 1})
	_ = rn.Step(Message{Type: MsgVote, From: 2, To: 3, Term: term, LastLogIndex: 1, LastLogTerm: 1})
	rd, _ := rn.Ready()
	if len(rd.Messages) != 2 || rd.Messages[0].Reject || !rd.Messages[1].Reject {
		t.Fatalf("expected grant then reject, got %+v", rd.Messages)
	}
}

// TestFigure8CommitRule is a white-box version of the paper's Figure 8: a
// leader must not commit an entry from a previous term just because it is
// stored on a majority.
func TestFigure8CommitRule(t *testing.T) {
	// Index 1 is the bootstrap config (term 1); index 2 is an entry from
	// term 2 that nodes 1 and 2 have but node 3 lacks.
	old := []Entry{{Index: 2, Term: 2, Data: []byte("old")}}
	tn := newTestNet(t, 3, map[NodeID][]Entry{1: old, 2: old}, map[NodeID]uint64{1: 2, 2: 2, 3: 2})
	tn.nodes[1].campaign(false)
	tn.collect(1)
	// Deliver only the votes, not any appends.
	tn.drop = func(m Message) bool { return m.Type == MsgApp }
	tn.deliverAll()
	leader := tn.nodes[1]
	if leader.role != Leader || leader.term != 3 {
		t.Fatalf("node 1: role %v term %d", leader.role, leader.term)
	}
	// Node 3 acknowledges index 2 (the old-term entry) but not the no-op
	// at index 3. Index 2 is now on all three servers.
	_ = leader.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 3, MatchIndex: 2})
	_ = leader.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 3, MatchIndex: 2})
	if leader.log.commit >= 2 {
		t.Fatalf("committed old-term entry by counting replicas: commit=%d", leader.log.commit)
	}
	// Once the current-term no-op is on a majority, both commit.
	_ = leader.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 3, MatchIndex: 3})
	if leader.log.commit != 3 {
		t.Fatalf("commit = %d, want 3", leader.log.commit)
	}
}

func TestConflictHint(t *testing.T) {
	// Follower log terms: 1 (bootstrap), 2, 2, 2. Leader's: 1, 3, 3, 3, 3.
	f := []Entry{{Index: 2, Term: 2}, {Index: 3, Term: 2}, {Index: 4, Term: 2}}
	tn := newTestNet(t, 2, map[NodeID][]Entry{2: f}, map[NodeID]uint64{2: 2})
	rn := tn.nodes[2]
	_ = rn.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 4, PrevLogTerm: 3})
	rd, _ := rn.Ready()
	m := rd.Messages[0]
	if !m.Reject || m.ConflictTerm != 2 || m.ConflictIndex != 2 {
		t.Fatalf("conflict hint = %+v, want term 2 index 2", m)
	}
	// Too-short follower.
	_ = rn.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 3, PrevLogIndex: 9, PrevLogTerm: 3})
	rd, _ = rn.Ready()
	if m := rd.Messages[0]; !m.Reject || m.ConflictTerm != 0 || m.ConflictIndex != 5 {
		t.Fatalf("short-log hint = %+v, want index 5", m)
	}
}

func TestCommitUsesLastNewEntry(t *testing.T) {
	// The follower has a stale suffix (index 3, term 1). The leader sends
	// only entry 2 with commit 5; the follower must commit 2, not 3.
	f := []Entry{{Index: 2, Term: 1}, {Index: 3, Term: 1}}
	tn := newTestNet(t, 2, map[NodeID][]Entry{2: f}, map[NodeID]uint64{2: 1})
	rn := tn.nodes[2]
	_ = rn.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 2, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []Entry{{Index: 2, Term: 1}}, Commit: 5})
	if rn.log.commit != 2 {
		t.Fatalf("commit = %d, want 2", rn.log.commit)
	}
}

func TestReadIndexRequiresQuorum(t *testing.T) {
	tn := newTestNet(t, 3, nil, nil)
	tn.campaign(1)
	leader := tn.nodes[1]
	if err := leader.ReadIndex(42); err != nil {
		t.Fatal(err)
	}
	tn.collect(1)
	if len(tn.reads) != 0 {
		t.Fatal("read confirmed without a heartbeat round")
	}
	// Heartbeat acks from a majority confirm the read at the commit index.
	tn.deliverAll()
	if len(tn.reads) != 1 || tn.reads[0].Ctx != 42 || tn.reads[0].Index != leader.log.commit {
		t.Fatalf("read states = %+v (commit %d)", tn.reads, leader.log.commit)
	}
	// With followers unreachable, a read is never confirmed.
	tn.reads = nil
	tn.drop = func(Message) bool { return true }
	_ = leader.ReadIndex(43)
	tn.collect(1)
	tn.deliverAll()
	if len(tn.reads) != 0 {
		t.Fatalf("read confirmed without a quorum: %+v", tn.reads)
	}
	// Followers refuse.
	if err := tn.nodes[2].ReadIndex(1); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("follower ReadIndex: %v", err)
	}
}

func TestStaleLeaderStepsDownOnHigherTermReply(t *testing.T) {
	tn := newTestNet(t, 3, nil, nil)
	tn.campaign(1)
	_ = tn.nodes[1].Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 99, Reject: true})
	if tn.nodes[1].role != Follower || tn.nodes[1].term != 99 {
		t.Fatalf("role %v term %d", tn.nodes[1].role, tn.nodes[1].term)
	}
}
