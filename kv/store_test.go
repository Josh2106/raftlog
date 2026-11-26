package kv

import (
	"testing"

	"github.com/Josh2106/raftlog/raft"
)

func entry(t *testing.T, c Command) raft.Entry {
	t.Helper()
	b, err := c.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return raft.Entry{Type: raft.EntryNormal, Data: b}
}

func TestStoreApply(t *testing.T) {
	s := NewStore()
	s.Apply(entry(t, Command{Op: OpPut, Key: "a", Value: "1"}))
	s.Apply(entry(t, Command{Op: OpPut, Key: "b", Value: "2"}))
	s.Apply(entry(t, Command{Op: OpDelete, Key: "b"}))
	if v, ok := s.Get("a"); !ok || v != "1" {
		t.Fatalf("a = %q, %v", v, ok)
	}
	if _, ok := s.Get("b"); ok {
		t.Fatal("b should be deleted")
	}
	res := s.Apply(raft.Entry{Data: []byte("not json")}).(ApplyResult)
	if res.Err == nil {
		t.Fatal("expected error for malformed command")
	}
}

func TestStoreDeduplicates(t *testing.T) {
	s := NewStore()
	s.Apply(entry(t, Command{Op: OpPut, Key: "k", Value: "v1", ClientID: 7, Seq: 1}))
	s.Apply(entry(t, Command{Op: OpPut, Key: "k", Value: "v2", ClientID: 7, Seq: 2}))
	// A delayed retry of request 1 must not roll the value back.
	res := s.Apply(entry(t, Command{Op: OpPut, Key: "k", Value: "v1", ClientID: 7, Seq: 1})).(ApplyResult)
	if !res.Duplicate {
		t.Fatal("retry not flagged as duplicate")
	}
	if v, _ := s.Get("k"); v != "v2" {
		t.Fatalf("k = %q, want v2", v)
	}
}

func TestStoreSnapshotRoundTrip(t *testing.T) {
	s := NewStore()
	s.Apply(entry(t, Command{Op: OpPut, Key: "k", Value: "v", ClientID: 1, Seq: 5}))
	snap, err := s.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	r := NewStore()
	if err := r.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if v, _ := r.Get("k"); v != "v" {
		t.Fatalf("restored k = %q", v)
	}
	// Session table survives the snapshot.
	res := r.Apply(entry(t, Command{Op: OpPut, Key: "k", Value: "old", ClientID: 1, Seq: 5})).(ApplyResult)
	if !res.Duplicate {
		t.Fatal("dedup state lost in snapshot")
	}
	if err := r.Restore(nil); err != nil || r.Len() != 0 {
		t.Fatalf("restore(nil): %v, len %d", err, r.Len())
	}
}
