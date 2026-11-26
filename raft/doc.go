// Package raft implements the Raft consensus algorithm as described in
// "In Search of an Understandable Consensus Algorithm (Extended Version)"
// by Diego Ongaro and John Ousterhout, with the following extensions from
// Ongaro's PhD dissertation:
//
//   - Pre-vote (§9.6) and leader stickiness (§4.2.3), so that partitioned or
//     removed servers cannot disrupt a healthy cluster by inflating terms.
//   - Check-quorum: a leader that cannot reach a majority for an election
//     timeout steps down, so clients stop talking to a stale leader.
//   - Single-server membership changes (§4.1). Joint consensus is NOT
//     implemented.
//   - Linearizable reads via ReadIndex (§6.4). Leader leases are NOT used,
//     so read safety does not depend on bounded clock drift.
//   - Log compaction with snapshots and InstallSnapshot (§7 of the paper).
//
// The package is split into two layers:
//
// RawNode is a deterministic, single-threaded state machine. It has no
// goroutines, timers, or I/O other than calls to a Storage. Time advances
// only when the caller invokes Tick, and messages arrive only through Step.
// Output (messages to send, entries to apply, read confirmations) is
// collected with Ready. This makes the core fully reproducible under a
// seeded simulator (see package sim).
//
// Node wraps a RawNode in a goroutine with a real ticker, a Transport, and a
// StateMachine, and exposes a blocking, context-aware API (Propose,
// ReadIndex, AddMember, RemoveMember) suitable for building services such as
// the replicated key-value store in package kv.
package raft
