package sim

import (
	"fmt"
	"testing"
	"time"

	"github.com/Josh2106/raftlog/raft"
)

// Benchmarks on the simulated network. Wall-clock ns/op is the CPU cost of
// running the protocol (all nodes, one goroutine); the custom metrics report
// latency and throughput in virtual time, which depend only on the protocol
// and the configured network (1-5ms one-way latency by default).

func benchLeader(b *testing.B, nodes int) (*Cluster, raft.NodeID) {
	c := New(defaultConfig(nodes, 1))
	if !c.RunUntil(func() bool { _, ok := c.Leader(); return ok }, 5*time.Second) {
		b.Fatal("no leader")
	}
	id, _ := c.Leader()
	c.RunFor(100 * time.Millisecond) // let the no-op commit
	return c, id
}

// BenchmarkSimCommitLatency proposes one entry at a time and waits for the
// leader to commit it.
func BenchmarkSimCommitLatency(b *testing.B) {
	for _, nodes := range []int{3, 5} {
		b.Run(fmt.Sprintf("nodes=%d", nodes), func(b *testing.B) {
			c, leader := benchLeader(b, nodes)
			data := cmd(1)
			var virt time.Duration
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				start := c.Now()
				idx, _, err := c.Propose(leader, data)
				if err != nil {
					b.Fatal(err)
				}
				for c.Node(leader).LastApplied() < idx {
					c.RunFor(100 * time.Microsecond)
				}
				virt += c.Now() - start
			}
			b.ReportMetric(float64(virt.Microseconds())/1000/float64(b.N), "virt-ms/commit")
			if err := c.Err(); err != nil {
				b.Fatal(err)
			}
		})
	}
}

// BenchmarkSimThroughput keeps the leader saturated with bursts of
// proposals and reports committed entries per virtual second.
func BenchmarkSimThroughput(b *testing.B) {
	for _, nodes := range []int{3, 5} {
		b.Run(fmt.Sprintf("nodes=%d", nodes), func(b *testing.B) {
			c, leader := benchLeader(b, nodes)
			data := cmd(1)
			startIdx := c.Node(leader).LastApplied()
			start := c.Now()
			b.ResetTimer()
			var last uint64
			for i := 0; i < b.N; i++ {
				idx, _, err := c.Propose(leader, data)
				if err != nil {
					b.Fatal(err)
				}
				last = idx
				if i%1000 == 999 {
					c.RunFor(time.Millisecond) // offered load: 1000 proposals per virtual ms
				}
			}
			for c.Node(leader).LastApplied() < last {
				c.RunFor(time.Millisecond)
			}
			elapsed := c.Now() - start
			committed := c.Node(leader).LastApplied() - startIdx
			b.ReportMetric(float64(committed)/elapsed.Seconds(), "virt-commits/s")
			if err := c.Err(); err != nil {
				b.Fatal(err)
			}
		})
	}
}
