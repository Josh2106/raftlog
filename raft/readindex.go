package raft

// This file implements linearizable reads with ReadIndex (dissertation
// §6.4), which serves reads without appending to the log:
//
//  1. The leader records its commitIndex as the read's readIndex. It must
//     first have committed an entry from its current term (its no-op),
//     otherwise its commitIndex may be behind the cluster's.
//  2. The leader confirms it is still leader by collecting heartbeat
//     acknowledgements from a majority for a heartbeat round that started
//     after the read arrived. Rounds are numbered with readSeq.
//  3. Once the state machine has applied readIndex, the read is served
//     locally.
//
// Leader leases (§6.4.1) are NOT implemented: they would save the heartbeat
// round but make correctness depend on bounded clock drift.

type readRequest struct {
	ctx   uint64
	index uint64
	seq   uint64 // 0 until a heartbeat round has been started for it
}

// ReadIndex requests a linearizable read. ctx is an opaque caller-chosen
// identifier returned in the matching ReadState (or DroppedReads if
// leadership is lost first). Only the leader can serve ReadIndex.
func (r *RawNode) ReadIndex(ctx uint64) error {
	if r.err != nil {
		return r.err
	}
	if r.role != Leader {
		return r.notLeader()
	}
	r.pendingReads = append(r.pendingReads, &readRequest{ctx: ctx})
	if r.committedInTerm() {
		r.startReadRound()
	}
	return nil
}

// startReadRound assigns readIndex and a new heartbeat round to all reads
// still waiting for one, and broadcasts that round.
func (r *RawNode) startReadRound() {
	started := false
	for _, req := range r.pendingReads {
		if req.seq == 0 {
			if !started {
				r.readSeq++
				started = true
			}
			req.index = r.log.commit
			req.seq = r.readSeq
		}
	}
	if !started {
		return
	}
	r.advanceReads() // single-member clusters confirm immediately
	if len(r.pendingReads) > 0 {
		r.bcastHeartbeat()
	}
}

// advanceReads releases, in order, every pending read whose heartbeat round
// has been acknowledged by a majority.
func (r *RawNode) advanceReads() {
	for len(r.pendingReads) > 0 {
		req := r.pendingReads[0]
		if req.seq == 0 || !r.roundAcked(req.seq) {
			return
		}
		r.readStates = append(r.readStates, ReadState{Ctx: req.ctx, Index: req.index})
		r.pendingReads = r.pendingReads[1:]
	}
}

func (r *RawNode) roundAcked(seq uint64) bool {
	acks := 0
	for _, m := range r.members {
		if m.ID == r.id || r.readAcks[m.ID] >= seq {
			acks++
		}
	}
	return acks >= r.members.Quorum()
}

// onCommitInTerm runs whenever the leader advances its commit index (always
// to an entry of its own term).
func (r *RawNode) onCommitInTerm() {
	r.startReadRound()
}
