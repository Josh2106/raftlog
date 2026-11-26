package raft

import (
	"context"
	"fmt"
	"testing"
)

// Benchmarks of the real, goroutine-based Node: three nodes in one process
// connected by channels (no network), so these measure the cost of the
// implementation itself plus, for the file variants, fsync.

func benchCluster(b *testing.B, file bool) *testCluster {
	open := func(NodeID) Storage { return NewMemoryStorage() }
	if file {
		open = func(NodeID) Storage {
			s, err := OpenFileStorage(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			return s
		}
	}
	tc := newTestCluster(b, 3, open, 0)
	b.Cleanup(func() {
		tc.stop() // idempotent; must run before the storage is closed
		for _, s := range tc.stores {
			s.Close()
		}
	})
	return tc
}

func benchPropose(b *testing.B, file, parallel bool) {
	tc := benchCluster(b, file)
	leader := tc.waitLeader()
	ctx := context.Background()
	data := kvCmd("key", "value-0123456789")
	b.ReportAllocs()
	b.ResetTimer()
	if !parallel {
		for i := 0; i < b.N; i++ {
			if _, err := leader.Propose(ctx, data); err != nil {
				b.Fatal(err)
			}
		}
		return
	}
	b.SetParallelism(16) // 16 * GOMAXPROCS concurrent proposers
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := leader.Propose(ctx, data); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkNodeCommit measures end-to-end commit latency (sequential) and
// throughput (concurrent proposers, where batching/group commit kicks in).
func BenchmarkNodeCommit(b *testing.B) {
	for _, file := range []bool{false, true} {
		for _, parallel := range []bool{false, true} {
			name := fmt.Sprintf("storage=%s/mode=%s", map[bool]string{false: "memory", true: "file+fsync"}[file],
				map[bool]string{false: "sequential", true: "concurrent"}[parallel])
			b.Run(name, func(b *testing.B) { benchPropose(b, file, parallel) })
		}
	}
}

func BenchmarkReadIndex(b *testing.B) {
	tc := benchCluster(b, false)
	leader := tc.waitLeader()
	ctx := context.Background()
	if _, err := leader.Propose(ctx, kvCmd("k", "v")); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := leader.ReadIndex(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkFileStorageSave(b *testing.B) {
	for _, batch := range []int{1, 64} {
		b.Run(fmt.Sprintf("batch=%d", batch), func(b *testing.B) {
			s, err := OpenFileStorage(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			data := make([]byte, 100)
			ents := make([]Entry, batch)
			b.SetBytes(int64(batch * len(data)))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := range ents {
					ents[j] = Entry{Index: uint64(i*batch + j + 1), Term: 1, Data: data}
				}
				if err := s.Save(nil, ents); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
