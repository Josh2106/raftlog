package sim

import (
	"testing"
	"time"

	"github.com/Josh2106/raftlog/raft"
)

// Tests in this file are modelled on the MIT 6.5840 Lab 3A (leader
// election) tests, run against the deterministic simulator.

func TestInitialElection(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(3, seed))
		checkOneLeader(t, c)
		term1 := checkTerms(t, c)
		if term1 < 1 {
			t.Fatalf("term is %d, but should be at least 1", term1)
		}
		// With no failures, the leader and term should stay the same.
		c.RunFor(2 * time.Second)
		if term2 := checkTerms(t, c); term1 != term2 {
			t.Fatalf("term changed from %d to %d with no failures", term1, term2)
		}
		checkOneLeader(t, c)
		finish(t, c)
	})
}

func TestReElection(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(3, seed))
		leader1 := checkOneLeader(t, c)

		// If the leader disconnects, a new one should be elected.
		c.Isolate(leader1)
		leader2 := checkOneLeader(t, c)
		if leader2 == leader1 {
			t.Fatalf("old leader %d still leader of the majority", leader1)
		}

		// The old leader rejoining must not disturb the new leader.
		c.Heal()
		if got := checkOneLeader(t, c); got != leader2 {
			t.Fatalf("leader changed from %d to %d after old leader rejoined", leader2, got)
		}

		// No quorum: no leader.
		c.Partition(ids(int(leader2)))
		c.RunFor(2 * time.Second)
		checkNoLeader(t, c, c.Nodes()[0].ID, c.Nodes()[1].ID, c.Nodes()[2].ID)

		// Quorum restored.
		c.Heal()
		checkOneLeader(t, c)
		finish(t, c)
	})
}

func TestManyElectionsUnderPartitions(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(7, seed))
		checkOneLeader(t, c)
		for iter := 0; iter < 10; iter++ {
			// Disconnect three random servers; the other four are a
			// majority and must elect (or keep) a leader.
			perm := c.Rand().Perm(7)
			var majority []raft.NodeID
			for _, p := range perm[3:] {
				majority = append(majority, raft.NodeID(p+1))
			}
			c.Partition(majority)
			checkOneLeader(t, c)
			c.Heal()
		}
		checkOneLeader(t, c)
		finish(t, c)
	})
}

// TestPreVotePreventsDisruption checks that a server partitioned away does
// not inflate its term (thanks to pre-vote) and therefore does not depose
// the leader when it rejoins.
func TestPreVotePreventsDisruption(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(5, seed))
		leader := checkOneLeader(t, c)
		term := c.Node(leader).RN.SoftState().Term
		victim := others(c, leader)[0]
		c.Isolate(victim)
		c.RunFor(5 * time.Second) // many election timeouts
		if vt := c.Node(victim).RN.SoftState().Term; vt != term {
			t.Fatalf("isolated node's term grew from %d to %d despite pre-vote", term, vt)
		}
		c.Heal()
		c.RunFor(time.Second)
		if got, _ := c.Leader(); got != leader || c.Node(leader).RN.SoftState().Term != term {
			t.Fatalf("leader disrupted: was %d (t%d), now %d (t%d)", leader, term, got, c.Node(got).RN.SoftState().Term)
		}
		finish(t, c)
	})
}

// TestCheckQuorumStepsDown checks that a leader cut off from the majority
// stops acting as leader within a couple of election timeouts.
func TestCheckQuorumStepsDown(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(3, seed))
		leader := checkOneLeader(t, c)
		c.Isolate(leader)
		c.RunFor(500 * time.Millisecond)
		if c.Node(leader).RN.SoftState().Role == raft.Leader {
			t.Fatalf("isolated leader %d did not step down", leader)
		}
		finish(t, c)
	})
}
