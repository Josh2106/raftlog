package sim

import (
	"testing"
	"time"

	"github.com/Josh2106/raftlog/raft"
)

// Tests modelled on MIT 6.5840 Lab 3B (log replication) and 3C
// (persistence, Figure 8, unreliable networks).

func TestBasicAgree(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(3, seed))
		checkOneLeader(t, c)
		for i := 1; i <= 3; i++ {
			one(t, c, cmd(100+i), 3, false)
		}
		finish(t, c)
	})
}

func TestFailAgree(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(3, seed))
		one(t, c, cmd(101), 3, false)
		leader := checkOneLeader(t, c)
		follower := others(c, leader)[0]
		c.Isolate(follower)
		// The remaining two can still agree.
		one(t, c, cmd(102), 2, false)
		one(t, c, cmd(103), 2, false)
		// The follower catches up after rejoining.
		c.Heal()
		one(t, c, cmd(104), 3, true)
		one(t, c, cmd(105), 3, true)
		finish(t, c)
	})
}

func TestFailNoAgree(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(5, seed))
		one(t, c, cmd(10), 5, false)
		leader := checkOneLeader(t, c)
		// Isolate three of five followers: no majority.
		fs := others(c, leader)
		c.Partition(append([]raft.NodeID{leader}, fs[3]))
		index, _, err := c.Propose(leader, cmd(20))
		if err != nil {
			t.Fatalf("leader rejected proposal: %v", err)
		}
		c.RunFor(2 * time.Second)
		if n, _ := c.NCommitted(index); n > 0 {
			t.Fatalf("%d committed but no majority", n)
		}
		c.Heal()
		leader2 := checkOneLeader(t, c)
		index2, _, err := c.Propose(leader2, cmd(30))
		if err != nil {
			t.Fatalf("leader2 rejected proposal: %v", err)
		}
		if index2 < 2 || index2 > index+2 {
			t.Fatalf("unexpected index %d", index2)
		}
		one(t, c, cmd(1000), 5, true)
		finish(t, c)
	})
}

func TestRejoin(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(3, seed))
		one(t, c, cmd(101), 3, true)

		// Leader network failure; it keeps accepting proposals that
		// can never commit.
		leader1 := checkOneLeader(t, c)
		c.Isolate(leader1)
		for _, v := range []int{102, 103, 104} {
			_, _, _ = c.Propose(leader1, cmd(v))
		}
		// New leader commits, then is also partitioned.
		one(t, c, cmd(103), 2, true)
		leader2 := checkOneLeader(t, c)
		c.Partition(append(others(c, leader1, leader2), leader1))
		// Old leader connected again with the remaining follower; its
		// uncommitted entries must be overwritten.
		one(t, c, cmd(104), 2, true)
		c.Heal()
		one(t, c, cmd(105), 3, true)
		finish(t, c)
	})
}

// TestBackup checks that a leader can quickly bring far-behind and
// divergent followers up to date. Combined with TestBacktrackingIsFast, it
// exercises the conflictIndex/conflictTerm optimisation.
func TestBackup(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(5, seed))
		one(t, c, cmd(1), 5, true)

		// Put leader and one follower in a minority partition and have
		// them accumulate 50 uncommittable entries.
		leader1 := checkOneLeader(t, c)
		fs := others(c, leader1)
		c.Partition([]raft.NodeID{leader1, fs[0]}, fs[1:])
		for i := 0; i < 50; i++ {
			_, _, _ = c.Propose(leader1, cmd(1000+i))
		}
		c.RunFor(500 * time.Millisecond)

		// The majority commits 50 entries of its own.
		for i := 0; i < 50; i++ {
			one(t, c, cmd(2000+i), 3, true)
		}

		// Now another partition of the majority leaves a lone leader
		// with more uncommitted entries.
		leader2 := checkOneLeader(t, c)
		var other raft.NodeID
		for _, id := range fs[1:] {
			if id != leader2 {
				other = id
				break
			}
		}
		c.Partition([]raft.NodeID{leader1, fs[0], other}, others(c, leader1, fs[0], other))
		for i := 0; i < 50; i++ {
			_, _, _ = c.Propose(leader2, cmd(3000+i))
		}
		c.RunFor(500 * time.Millisecond)

		// The original minority plus `other` now forms the majority and
		// must reconcile 50 divergent entries.
		for i := 0; i < 50; i++ {
			one(t, c, cmd(4000+i), 3, true)
		}

		c.Heal()
		one(t, c, cmd(5000), 5, true)
		finish(t, c)
	})
}

// TestBacktrackingIsFast checks that a follower with a long divergent
// suffix is repaired in O(terms) round trips, not O(entries).
func TestBacktrackingIsFast(t *testing.T) {
	c := New(defaultConfig(3, 42))
	leader := checkOneLeader(t, c)
	fs := others(c, leader)
	// Leader accumulates 200 uncommitted entries in its own term.
	c.Partition([]raft.NodeID{leader}, fs)
	for i := 0; i < 200; i++ {
		_, _, _ = c.Propose(leader, cmd(i))
	}
	// Majority elects a new leader and commits 200 entries.
	for i := 0; i < 200; i++ {
		one(t, c, cmd(10000+i), 2, true)
	}
	c.Heal()
	before := c.Stats.Delivered
	one(t, c, cmd(99999), 3, true)
	msgs := c.Stats.Delivered - before
	// One-by-one backtracking would need at least 2*200 messages to the
	// old leader alone.
	if msgs > 150 {
		t.Fatalf("catching up the old leader took %d messages; backtracking is not fast", msgs)
	}
	finish(t, c)
}

func TestPersistCrashAll(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(defaultConfig(3, seed))
		one(t, c, cmd(11), 3, true)
		for _, n := range c.Nodes() {
			c.Crash(n.ID)
		}
		for _, n := range c.Nodes() {
			c.Restart(n.ID)
		}
		one(t, c, cmd(12), 3, true)

		leader1 := checkOneLeader(t, c)
		c.Crash(leader1)
		c.Restart(leader1)
		one(t, c, cmd(13), 3, true)

		leader2 := checkOneLeader(t, c)
		c.Crash(leader2)
		one(t, c, cmd(14), 2, true)
		c.Restart(leader2)
		// Wait for leader2 to catch up from its persisted log.
		if !c.RunUntil(func() bool { return c.Node(leader2).LastApplied() >= c.MaxApplied() }, 5*time.Second) {
			t.Fatalf("restarted node did not catch up")
		}
		one(t, c, cmd(16), 3, true)
		finish(t, c)
	})
}

// TestFigure8 repeatedly crashes leaders at random moments, producing the
// situations of the paper's Figure 8 in which an entry from an old term is
// stored on a majority but must not be considered committed. The safety
// checker verifies on every step that no applied entry is ever overwritten.
func TestFigure8(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		cfg := defaultConfig(5, seed)
		// One entry per MsgApp widens the window in which an old-term
		// entry is on a majority but the new leader's no-op is not.
		cfg.MaxEntriesPerMsg = 1
		c := New(cfg)
		r := c.Rand()
		one(t, c, cmd(r.Int()), 1, true)
		nup := 5
		for iters := 0; iters < 300; iters++ {
			if id, ok := c.Leader(); ok {
				_, _, _ = c.Propose(id, cmd(r.Int()))
				if r.Intn(1000) < 100 {
					c.RunFor(time.Duration(r.Int63n(500)) * time.Millisecond)
				} else {
					c.RunFor(time.Duration(r.Int63n(13)) * time.Millisecond)
				}
				if l, ok := c.Leader(); ok && l == id {
					c.Crash(id)
					nup--
				}
			} else {
				c.RunFor(time.Duration(r.Int63n(13)) * time.Millisecond)
			}
			if nup < 3 {
				s := raft.NodeID(r.Intn(5) + 1)
				if !c.Node(s).Up {
					c.Restart(s)
					nup++
				}
			}
		}
		for _, n := range c.Nodes() {
			c.Restart(n.ID)
		}
		one(t, c, cmd(r.Int()), 5, true)
		finish(t, c)
	})
}

func TestUnreliableAgree(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		cfg := defaultConfig(5, seed)
		cfg.Network = Unreliable()
		c := New(cfg)
		for iter := 1; iter < 50; iter++ {
			for j := 0; j < 4; j++ {
				if id, ok := c.Leader(); ok {
					_, _, _ = c.Propose(id, cmd(100*iter+j))
				}
			}
			one(t, c, cmd(iter), 1, true)
		}
		c.SetNetwork(Reliable())
		one(t, c, cmd(100), 5, true)
		finish(t, c)
	})
}

// TestFigure8Unreliable is TestFigure8 on a network that drops, duplicates
// and severely reorders messages, with partitions instead of crashes.
func TestFigure8Unreliable(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		cfg := defaultConfig(5, seed)
		cfg.Network = Unreliable()
		cfg.MaxEntriesPerMsg = 1
		c := New(cfg)
		r := c.Rand()
		one(t, c, cmd(r.Intn(10000)), 1, true)
		isolated := map[raft.NodeID]bool{}
		nup := 5
		for iters := 0; iters < 300; iters++ {
			if iters == 200 {
				c.SetNetwork(NetworkConfig{MinLatency: time.Millisecond, MaxLatency: 20 * time.Millisecond,
					DropRate: 0.1, LongDelayRate: 0.3, LongDelay: 2 * time.Second})
			}
			if id, ok := c.Leader(); ok && !isolated[id] {
				_, _, _ = c.Propose(id, cmd(r.Intn(10000)))
				if r.Intn(1000) < 100 {
					c.RunFor(time.Duration(r.Int63n(500)) * time.Millisecond)
				} else {
					c.RunFor(time.Duration(r.Int63n(13)) * time.Millisecond)
				}
				if r.Intn(1000) < 500 {
					isolated[id] = true
					nup--
				}
			} else {
				c.RunFor(time.Duration(r.Int63n(13)) * time.Millisecond)
			}
			if nup < 3 {
				s := raft.NodeID(r.Intn(5) + 1)
				if isolated[s] {
					delete(isolated, s)
					nup++
				}
			}
			var connected []raft.NodeID
			for _, n := range c.Nodes() {
				if !isolated[n.ID] {
					connected = append(connected, n.ID)
				}
			}
			c.Partition(connected)
		}
		c.Heal()
		c.SetNetwork(Reliable())
		one(t, c, cmd(r.Intn(10000)), 5, true)
		finish(t, c)
	})
}
