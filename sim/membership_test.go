package sim

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Josh2106/raftlog/raft"
)

// changeMembership proposes cc on the current leader (retrying across
// leader changes) and waits until the change is applied by the leader.
func changeMembership(t *testing.T, c *Cluster, cc raft.ConfChange) {
	t.Helper()
	deadline := c.Now() + 10*time.Second
	for c.Now() < deadline {
		leader, ok := c.Leader()
		if !ok {
			c.RunFor(50 * time.Millisecond)
			continue
		}
		index, term, err := c.ProposeConfChange(leader, cc)
		if err != nil {
			if errors.Is(err, raft.ErrNotReady) || errors.Is(err, raft.ErrConfChangeInProgress) || errors.Is(err, raft.ErrNotLeader) {
				c.RunFor(50 * time.Millisecond)
				continue
			}
			t.Fatalf("propose %+v: %v", cc, err)
		}
		if c.RunUntil(func() bool {
			e := c.committed[index]
			return c.MaxApplied() >= index && e.Term == term
		}, 3*time.Second) {
			return
		}
	}
	t.Fatalf("membership change %+v did not commit", cc)
}

func membersOf(c *Cluster, id raft.NodeID) raft.Membership {
	return c.Node(id).RN.Members()
}

func TestAddNode(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(3, seed))
		for i := 0; i < 20; i++ {
			one(t, c, cmd(i), 3, true)
		}
		c.AddNode(4)
		changeMembership(t, c, raft.ConfChange{Type: raft.AddNode, NodeID: 4, Addr: "sim-4"})
		one(t, c, cmd(100), 4, true)
		if !membersOf(c, 4).Contains(4) || len(membersOf(c, 4)) != 4 {
			t.Fatalf("node 4 has membership %v", membersOf(c, 4))
		}
		// Quorum is now 3 of 4: one failure is tolerated, including the
		// new node's peers.
		leader := checkOneLeader(t, c)
		c.Crash(others(c, leader, 4)[0])
		one(t, c, cmd(101), 3, true)
		finish(t, c)
	})
}

func TestAddNodeViaSnapshot(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(snapConfig(3, seed))
		for i := 0; i < 50; i++ {
			one(t, c, cmd(i), 3, true)
		}
		c.AddNode(4)
		changeMembership(t, c, raft.ConfChange{Type: raft.AddNode, NodeID: 4, Addr: "sim-4"})
		one(t, c, cmd(100), 4, true)
		if c.Stats.SnapshotsSent == 0 {
			t.Fatal("new node should have been caught up with a snapshot")
		}
		checkSameState(t, c)
		finish(t, c)
	})
}

func TestRemoveFollower(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(5, seed))
		one(t, c, cmd(1), 5, true)
		leader := checkOneLeader(t, c)
		fs := others(c, leader)
		changeMembership(t, c, raft.ConfChange{Type: raft.RemoveNode, NodeID: fs[0]})
		changeMembership(t, c, raft.ConfChange{Type: raft.RemoveNode, NodeID: fs[1]})
		one(t, c, cmd(2), 3, true)
		// 3 members remain; quorum is 2. Crash one remaining follower.
		c.Crash(fs[2])
		one(t, c, cmd(3), 2, true)
		// The removed servers must not disrupt the cluster: their terms
		// can not win elections and pre-vote keeps terms stable.
		leader = checkOneLeader(t, c)
		term := c.Node(leader).RN.SoftState().Term
		c.RunFor(3 * time.Second)
		if got := c.Node(leader).RN.SoftState().Term; got != term {
			t.Fatalf("term changed %d -> %d: removed servers disrupted the cluster", term, got)
		}
		finish(t, c)
	})
}

func TestRemoveLeader(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(3, seed))
		one(t, c, cmd(1), 3, true)
		leader := checkOneLeader(t, c)
		changeMembership(t, c, raft.ConfChange{Type: raft.RemoveNode, NodeID: leader})
		c.RunFor(time.Second)
		if c.Node(leader).RN.SoftState().Role == raft.Leader {
			t.Fatalf("removed leader %d did not step down", leader)
		}
		newLeader := checkOneLeader(t, c)
		if newLeader == leader {
			t.Fatalf("removed node re-elected")
		}
		if membersOf(c, newLeader).Contains(leader) {
			t.Fatalf("new leader still lists %d: %v", leader, membersOf(c, newLeader))
		}
		one(t, c, cmd(2), 2, true)
		finish(t, c)
	})
}

func TestConfChangeOneAtATime(t *testing.T) {
	c := New(defaultConfig(3, 1))
	one(t, c, cmd(1), 3, true)
	leader := checkOneLeader(t, c)
	c.AddNode(4)
	c.AddNode(5)
	fs := others(c, leader, 4, 5)
	// Prevent commitment so the first change stays pending.
	c.Partition([]raft.NodeID{leader}, fs)
	if _, _, err := c.ProposeConfChange(leader, raft.ConfChange{Type: raft.AddNode, NodeID: 4, Addr: "sim-4"}); err != nil {
		t.Fatal(err)
	}
	_, _, err := c.ProposeConfChange(leader, raft.ConfChange{Type: raft.AddNode, NodeID: 5, Addr: "sim-5"})
	if !errors.Is(err, raft.ErrConfChangeInProgress) {
		t.Fatalf("second concurrent change: got %v, want ErrConfChangeInProgress", err)
	}
	if _, _, err := c.ProposeConfChange(leader, raft.ConfChange{Type: raft.RemoveNode, NodeID: 9}); err == nil {
		t.Fatal("removing a non-member should fail")
	}
	c.Heal()
	finish(t, c)
}

// TestMembershipChurn adds and removes servers repeatedly on an unreliable
// network while proposals flow, relying on the invariant checker.
func TestMembershipChurn(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		cfg := snapConfig(3, seed)
		cfg.Network = Unreliable()
		c := New(cfg)
		next := raft.NodeID(4)
		for iter := 0; iter < 6; iter++ {
			one(t, c, cmd(iter), 2, true)
			leader := checkOneLeader(t, c)
			members := membersOf(c, leader)
			if len(members) <= 3 || c.Rand().Intn(2) == 0 {
				c.AddNode(next)
				changeMembership(t, c, raft.ConfChange{Type: raft.AddNode, NodeID: next, Addr: fmt.Sprintf("sim-%d", next)})
				next++
			} else {
				victim := members[c.Rand().Intn(len(members))].ID
				changeMembership(t, c, raft.ConfChange{Type: raft.RemoveNode, NodeID: victim})
				c.RunFor(500 * time.Millisecond)
				c.Crash(victim)
			}
		}
		c.SetNetwork(Reliable())
		leader := checkOneLeader(t, c)
		one(t, c, cmd(999), len(membersOf(c, leader)), true)
		finish(t, c)
	})
}
