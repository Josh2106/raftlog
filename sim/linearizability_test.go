package sim

import (
	"testing"
	"time"

	"github.com/Josh2106/raftlog/lincheck"
	"github.com/Josh2106/raftlog/raft"
)

// chaos applies a random fault every interval: partition, heal, crash or
// restart. At most a minority is ever crashed at once.
func chaos(c *Cluster, steps int, interval time.Duration, crashes bool) {
	r := c.Rand()
	nodes := c.Nodes()
	for i := 0; i < steps; i++ {
		switch r.Intn(4) {
		case 0:
			// Random two-way partition.
			var a, b []raft.NodeID
			for _, n := range nodes {
				if r.Intn(2) == 0 {
					a = append(a, n.ID)
				} else {
					b = append(b, n.ID)
				}
			}
			c.Partition(a, b)
		case 1:
			c.Heal()
		case 2:
			if crashes {
				down := 0
				for _, n := range nodes {
					if !n.Up {
						down++
					}
				}
				if down < (len(nodes)-1)/2 {
					c.Crash(nodes[r.Intn(len(nodes))].ID)
				}
			}
		case 3:
			for _, n := range nodes {
				if !n.Up {
					c.Restart(n.ID)
					break
				}
			}
		}
		c.RunFor(interval)
	}
	c.Heal()
	for _, n := range nodes {
		c.Restart(n.ID)
	}
}

type linCase struct {
	name       string
	nodes      int
	network    NetworkConfig
	crashes    bool
	snapshots  bool
	staleReads bool
	// plainRaft disables pre-vote and check-quorum. Without check-quorum
	// a deposed leader can linger for a long time, which is exactly when
	// ReadIndex's quorum round matters.
	plainRaft bool
}

func runLinearizability(t *testing.T, seed int64, tc linCase) (lincheck.Result, *Workload) {
	cfg := defaultConfig(tc.nodes, seed)
	cfg.Network = tc.network
	if tc.plainRaft {
		cfg.PreVote, cfg.CheckQuorum = false, false
	}
	if tc.snapshots {
		cfg.SnapshotThreshold = 20
	}
	c := New(cfg)
	w := NewWorkload(c, WorkloadConfig{Clients: 5, Keys: 3, StaleReads: tc.staleReads})
	w.Start()
	chaos(c, 40, 250*time.Millisecond, tc.crashes)
	c.SetNetwork(Reliable())
	c.RunFor(2 * time.Second) // let in-flight operations finish
	w.Stop()
	c.RunFor(2 * time.Second)
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
	res := lincheck.Check(KVModel, w.History(), 30*time.Second)
	return res, w
}

func TestLinearizableKV(t *testing.T) {
	cases := []linCase{
		{name: "reliable", nodes: 3, network: Reliable()},
		{name: "unreliable", nodes: 5, network: Unreliable()},
		{name: "crashes", nodes: 5, network: Reliable(), crashes: true},
		{name: "unreliable+crashes+snapshots", nodes: 5, network: Unreliable(), crashes: true, snapshots: true},
		{name: "plain-raft+crashes", nodes: 5, network: Reliable(), crashes: true, plainRaft: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			forEachSeed(t, func(t *testing.T, seed int64) {
				res, w := runLinearizability(t, seed, tc)
				if res != lincheck.Ok {
					t.Fatalf("history of %d operations is %v", len(w.History()), res)
				}
				if w.Completed < 100 {
					t.Fatalf("only %d operations completed; cluster made too little progress", w.Completed)
				}
				t.Logf("%d operations linearizable", w.Completed)
			})
		})
	}
}

// TestCheckerCatchesStaleReads is a negative control: with reads served
// from any server's local state (no ReadIndex), partitions produce stale
// reads, and the checker must notice on at least one seed.
func TestCheckerCatchesStaleReads(t *testing.T) {
	tc := linCase{name: "stale", nodes: 5, network: Reliable(), staleReads: true}
	for seed := int64(1); seed <= 10; seed++ {
		res, _ := runLinearizability(t, seed, tc)
		if res == lincheck.Illegal {
			t.Logf("seed %d: stale reads detected as expected", seed)
			return
		}
	}
	t.Fatal("checker did not detect stale reads on any seed")
}
