package sim

import (
	"maps"
	"testing"
	"time"
)

// Tests modelled on MIT 6.5840 Lab 3D (log compaction).

func snapConfig(nodes int, seed int64) Config {
	cfg := defaultConfig(nodes, seed)
	cfg.SnapshotThreshold = 10
	return cfg
}

// checkSameState verifies every running node's KV state is identical.
func checkSameState(t *testing.T, c *Cluster) {
	t.Helper()
	target := c.MaxApplied()
	if !c.RunUntil(func() bool {
		for _, n := range c.Nodes() {
			if n.Up && n.LastApplied() < target {
				return false
			}
		}
		return true
	}, 5*time.Second) {
		t.Fatalf("nodes did not converge to applied index %d", target)
	}
	var ref map[string]string
	for _, n := range c.Nodes() {
		if !n.Up {
			continue
		}
		d := n.SM.Dump()
		if ref == nil {
			ref = d
		} else if !maps.Equal(ref, d) {
			t.Fatalf("state machines diverged: %v vs %v", ref, d)
		}
	}
}

func TestSnapshotBasic(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(snapConfig(3, seed))
		for i := 0; i < 100; i++ {
			one(t, c, cmd(i), 3, true)
		}
		for _, n := range c.Nodes() {
			if n.RN.SnapshotIndex() < 50 {
				t.Fatalf("node %d snapshot index %d: log not compacted", n.ID, n.RN.SnapshotIndex())
			}
		}
		checkSameState(t, c)
		finish(t, c)
	})
}

func snapInstall(t *testing.T, seed int64, crash, unreliable bool) {
	cfg := snapConfig(3, seed)
	if unreliable {
		cfg.Network = Unreliable()
	}
	c := New(cfg)
	one(t, c, cmd(0), 3, true)
	for iter := 0; iter < 10; iter++ {
		leader := checkOneLeader(t, c)
		victim := others(c, leader)[c.Rand().Intn(2)]
		if c.Rand().Intn(2) == 0 {
			victim = leader
		}
		if crash {
			c.Crash(victim)
		} else {
			c.Isolate(victim)
		}
		// Enough entries for the others to compact past the victim.
		for i := 0; i < 15; i++ {
			one(t, c, cmd(iter*100+i), 2, true)
		}
		if crash {
			c.Restart(victim)
		} else {
			c.Heal()
		}
		one(t, c, cmd(iter*100+99), 3, true)
	}
	if c.Stats.SnapshotsSent == 0 {
		t.Fatal("no InstallSnapshot was ever sent")
	}
	c.SetNetwork(Reliable())
	checkSameState(t, c)
	finish(t, c)
}

func TestSnapshotInstall(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) { snapInstall(t, seed, false, false) })
}

func TestSnapshotInstallUnreliable(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) { snapInstall(t, seed, false, true) })
}

func TestSnapshotInstallCrash(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) { snapInstall(t, seed, true, false) })
}

func TestSnapshotInstallUnreliableCrash(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) { snapInstall(t, seed, true, true) })
}

// TestSnapshotAllCrash crashes every node after compaction; each must
// recover from its snapshot plus the log suffix.
func TestSnapshotAllCrash(t *testing.T) {
	forEachSeed(t, func(t *testing.T, seed int64) {
		c := New(snapConfig(3, seed))
		for iter := 0; iter < 5; iter++ {
			for i := 0; i < 15; i++ {
				one(t, c, cmd(iter*100+i), 3, true)
			}
			before := c.MaxApplied()
			for _, n := range c.Nodes() {
				c.Crash(n.ID)
			}
			for _, n := range c.Nodes() {
				c.Restart(n.ID)
				if n.LastApplied() == 0 {
					t.Fatalf("node %d restarted without its snapshot", n.ID)
				}
			}
			idx := one(t, c, cmd(iter*100+99), 3, true)
			if idx <= before {
				t.Fatalf("index went backwards after restart: %d <= %d", idx, before)
			}
		}
		checkSameState(t, c)
		finish(t, c)
	})
}

// TestSnapshotDivergentFollower: a follower with a divergent,
// uncommitted suffix receives a snapshot that does not match its log and
// must discard the log entirely (§7 step 7).
func TestSnapshotDivergentFollower(t *testing.T) {
	c := New(snapConfig(3, 7))
	leader := checkOneLeader(t, c)
	c.Isolate(leader)
	for i := 0; i < 20; i++ {
		_, _, _ = c.Propose(leader, cmd(1000+i))
	}
	for i := 0; i < 30; i++ {
		one(t, c, cmd(i), 2, true)
	}
	c.Heal()
	one(t, c, cmd(99), 3, true)
	if c.Stats.SnapshotsSent == 0 {
		t.Fatal("expected the old leader to be repaired with a snapshot")
	}
	old := c.Node(leader)
	if old.RN.SnapshotIndex() == 0 {
		t.Fatal("old leader did not install a snapshot")
	}
	if _, ok := old.RN.Term(old.RN.SnapshotIndex()); !ok {
		t.Fatal("snapshot boundary term unknown")
	}
	checkSameState(t, c)
	finish(t, c)
}
