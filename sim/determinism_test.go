package sim

import (
	"testing"
	"time"
)

// runTrace runs a chaotic workload and returns the trace hash, the number of
// completed operations, and the final applied index.
func runTrace(seed int64) (uint64, int, uint64) {
	cfg := defaultConfig(5, seed)
	cfg.Network = Unreliable()
	cfg.SnapshotThreshold = 20
	cfg.Trace = true
	c := New(cfg)
	w := NewWorkload(c, WorkloadConfig{Clients: 3, Keys: 2})
	w.Start()
	chaos(c, 10, 200*time.Millisecond, true)
	c.RunFor(time.Second)
	return c.TraceHash(), w.Completed, c.MaxApplied()
}

// TestDeterminism checks that a seed fully determines a run: identical seeds
// give identical message traces, so any failure can be replayed exactly.
func TestDeterminism(t *testing.T) {
	h1, n1, a1 := runTrace(99)
	h2, n2, a2 := runTrace(99)
	if h1 != h2 || n1 != n2 || a1 != a2 {
		t.Fatalf("same seed, different runs: hash %x/%x ops %d/%d applied %d/%d", h1, h2, n1, n2, a1, a2)
	}
	h3, _, _ := runTrace(100)
	if h3 == h1 {
		t.Fatalf("different seeds produced identical traces")
	}
}
