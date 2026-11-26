package sim

import (
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/Josh2106/raftlog/kv"
	"github.com/Josh2106/raftlog/raft"
)

// seeds returns the seeds each randomized test runs with. Set
// RAFTLOG_SEEDS=N to run N seeds (default 5) for longer soak runs.
func seeds(t testing.TB) []int64 {
	n := 5
	if s := os.Getenv("RAFTLOG_SEEDS"); s != "" {
		v, err := strconv.Atoi(s)
		if err != nil || v <= 0 {
			t.Fatalf("bad RAFTLOG_SEEDS=%q", s)
		}
		n = v
	}
	out := make([]int64, n)
	for i := range out {
		out[i] = int64(i + 1)
	}
	return out
}

// forEachSeed runs f as a subtest per seed.
func forEachSeed(t *testing.T, f func(t *testing.T, seed int64)) {
	for _, s := range seeds(t) {
		t.Run(fmt.Sprintf("seed=%d", s), func(t *testing.T) { f(t, s) })
	}
}

func defaultConfig(nodes int, seed int64) Config {
	return Config{Nodes: nodes, Seed: seed, PreVote: true, CheckQuorum: true}
}

// finish fails the test on any invariant violation.
func finish(t *testing.T, c *Cluster) {
	t.Helper()
	c.CheckLogMatching()
	if err := c.Err(); err != nil {
		t.Fatal(err)
	}
}

// checkOneLeader waits for exactly one leader among the connected majority
// and returns it (6.5840 checkOneLeader).
func checkOneLeader(t *testing.T, c *Cluster) raft.NodeID {
	t.Helper()
	for i := 0; i < 10; i++ {
		c.RunFor(time.Duration(450+c.rng.Intn(100)) * time.Millisecond)
		byTerm := map[uint64][]raft.NodeID{}
		var last uint64
		for _, n := range c.Nodes() {
			if n.Up && n.RN.SoftState().Role == raft.Leader {
				term := n.RN.SoftState().Term
				byTerm[term] = append(byTerm[term], n.ID)
				last = max(last, term)
			}
		}
		for term, ids := range byTerm {
			if len(ids) > 1 {
				t.Fatalf("term %d has %d leaders: %v", term, len(ids), ids)
			}
		}
		if len(byTerm) > 0 {
			return byTerm[last][0]
		}
	}
	t.Fatalf("expected one leader, got none")
	return raft.None
}

func checkNoLeader(t *testing.T, c *Cluster, among ...raft.NodeID) {
	t.Helper()
	for _, id := range among {
		n := c.Node(id)
		if n.Up && n.RN.SoftState().Role == raft.Leader {
			t.Fatalf("expected no leader among %v, but %d claims to be leader", among, id)
		}
	}
}

func checkTerms(t *testing.T, c *Cluster) uint64 {
	t.Helper()
	var term uint64
	for _, n := range c.Nodes() {
		if !n.Up {
			continue
		}
		xt := n.RN.SoftState().Term
		if term == 0 {
			term = xt
		} else if term != xt {
			t.Fatalf("servers disagree on term")
		}
	}
	return term
}

// cmd returns a unique KV command used as a log payload.
func cmd(i int) []byte {
	b, _ := kv.Command{Op: kv.OpPut, Key: "x", Value: strconv.Itoa(i)}.Encode()
	return b
}

func one(t *testing.T, c *Cluster, data []byte, expected int, retry bool) uint64 {
	t.Helper()
	idx, err := c.One(data, expected, retry)
	if err != nil {
		if verr := c.Err(); verr != nil {
			t.Fatalf("%v; %v", err, verr)
		}
		t.Fatal(err)
	}
	return idx
}

func ids(xs ...int) []raft.NodeID {
	out := make([]raft.NodeID, len(xs))
	for i, x := range xs {
		out[i] = raft.NodeID(x)
	}
	return out
}

func others(c *Cluster, ex ...raft.NodeID) []raft.NodeID {
	var out []raft.NodeID
outer:
	for _, n := range c.Nodes() {
		for _, e := range ex {
			if n.ID == e {
				continue outer
			}
		}
		out = append(out, n.ID)
	}
	return out
}
