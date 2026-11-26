package raft

// progressState is the leader's replication mode for one follower, after the
// design used by etcd/raft:
//
//   - probe: the leader does not know where the follower's log diverges. It
//     sends one MsgApp at a time and waits for the reply, using the
//     conflict hint to back up quickly.
//   - replicate: the follower is known to match up to Match. The leader
//     pipelines MsgApps and advances Next optimistically.
//   - snapshot: the follower needs entries that were compacted; a snapshot
//     is in flight and appends are paused until it is acknowledged.
type progressState uint8

const (
	stateProbe progressState = iota
	stateReplicate
	stateSnapshot
)

func (s progressState) String() string {
	switch s {
	case stateProbe:
		return "probe"
	case stateReplicate:
		return "replicate"
	case stateSnapshot:
		return "snapshot"
	}
	return "unknown"
}

// progress is the leader's view of one follower (Figure 2, "Volatile state
// on leaders": nextIndex and matchIndex), plus flow-control state.
type progress struct {
	match uint64 // highest index known to be replicated on the follower
	next  uint64 // index of the next entry to send

	state           progressState
	paused          bool   // probe: a MsgApp is outstanding
	pendingSnapshot uint64 // snapshot: index of the snapshot in flight
	snapshotWait    int    // snapshot: ticks since the snapshot was sent

	// recentActive is set whenever the follower responds; check-quorum
	// clears it every election timeout.
	recentActive bool

	// heartbeatMatch is Match as of the previous heartbeat response. If a
	// pipelining follower acknowledges two heartbeats without Match moving
	// while entries are outstanding, the tail of the pipeline was lost.
	heartbeatMatch uint64
}

func (p *progress) isPaused() bool {
	switch p.state {
	case stateProbe:
		return p.paused
	case stateSnapshot:
		return true
	default:
		return false
	}
}

func (p *progress) becomeProbe() {
	p.state = stateProbe
	p.next = p.match + 1
	p.paused = false
	p.pendingSnapshot = 0
}

func (p *progress) becomeReplicate() {
	p.state = stateReplicate
	p.next = p.match + 1
	p.paused = false
}

func (p *progress) becomeSnapshot(index uint64) {
	p.state = stateSnapshot
	p.pendingSnapshot = index
	p.snapshotWait = 0
}

// maybeUpdate records that the follower matches up to n. It reports whether
// Match advanced.
func (p *progress) maybeUpdate(n uint64) bool {
	updated := false
	if p.match < n {
		p.match = n
		updated = true
	}
	if p.next < n+1 {
		p.next = n + 1
	}
	return updated
}

// ProgressStatus is an exported snapshot of a follower's progress, for
// status endpoints.
type ProgressStatus struct {
	Match        uint64 `json:"match"`
	Next         uint64 `json:"next"`
	State        string `json:"state"`
	RecentActive bool   `json:"recent_active"`
}
