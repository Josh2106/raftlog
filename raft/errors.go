package raft

import (
	"errors"
	"fmt"
)

// Sentinel errors returned by RawNode and Node. Use errors.Is to test for
// them; they may be wrapped with additional context.
var (
	// ErrNotLeader is returned when an operation that requires leadership
	// is attempted on a non-leader. The returned error is usually a
	// *NotLeaderError carrying a leader hint.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrProposalDropped is returned when a proposal was appended to this
	// server's log but was later overwritten by a different leader, so it
	// will never be applied.
	ErrProposalDropped = errors.New("raft: proposal dropped")
	// ErrLeadershipLost is returned to ReadIndex callers whose request was
	// pending when this server stopped being leader.
	ErrLeadershipLost = errors.New("raft: leadership lost before request completed")
	// ErrConfChangeInProgress is returned when a membership change is
	// requested while a previous one has not yet committed.
	ErrConfChangeInProgress = errors.New("raft: a membership change is already in progress")
	// ErrNotReady is returned when the leader has not yet committed an
	// entry from its current term (required before membership changes).
	ErrNotReady = errors.New("raft: leader has not committed an entry in its term yet")
	// ErrInvalidConfChange is returned for a change that would be a no-op
	// or would remove the last member.
	ErrInvalidConfChange = errors.New("raft: invalid membership change")
	// ErrStopped is returned by Node methods after the node has stopped.
	ErrStopped = errors.New("raft: node stopped")
	// ErrCompacted is returned when requesting entries that were discarded
	// by log compaction.
	ErrCompacted = errors.New("raft: requested index is compacted")
	// ErrCorrupt is returned by FileStorage when persisted data fails its
	// checksum somewhere other than a torn final record.
	ErrCorrupt = errors.New("raft: storage corrupt")
	// ErrSafety indicates a violated Raft invariant, e.g. a request to
	// truncate a committed entry. It always signals a bug or a corrupted
	// peer and should be treated as fatal.
	ErrSafety = errors.New("raft: safety violation")
)

// NotLeaderError is returned when a request reaches a server that is not the
// leader. Leader is None if no leader is currently known.
type NotLeaderError struct {
	Leader     NodeID
	LeaderAddr string
}

func (e *NotLeaderError) Error() string {
	if e.Leader == None {
		return "raft: not the leader (leader unknown)"
	}
	return fmt.Sprintf("raft: not the leader (leader is %d at %s)", e.Leader, e.LeaderAddr)
}

// Is makes errors.Is(err, ErrNotLeader) succeed.
func (e *NotLeaderError) Is(target error) bool { return target == ErrNotLeader }
