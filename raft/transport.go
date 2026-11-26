package raft

// Transport delivers Raft messages between servers. Raft tolerates message
// loss, duplication and reordering, so a Transport may drop messages (for
// example when a peer is unreachable or a send queue is full); it must never
// corrupt them.
//
// The receiving side of a transport hands messages to Node.Step.
type Transport interface {
	// Send queues messages for delivery. It must not block on the network.
	Send(msgs []Message)
	// SetMembership informs the transport of the current configuration so
	// it can (dis)connect peers. It is called on startup and whenever the
	// configuration changes.
	SetMembership(m Membership)
}

// StateMachine is the replicated application. Node calls its methods from a
// single goroutine, in log order.
type StateMachine interface {
	// Apply applies a committed EntryNormal entry and returns a result
	// that is handed back to the proposer (if the proposal was made on
	// this server).
	Apply(e Entry) any
	// Snapshot serializes the current state. It must reflect exactly the
	// entries applied so far.
	Snapshot() ([]byte, error)
	// Restore replaces the state with a snapshot produced by Snapshot.
	Restore(data []byte) error
}
