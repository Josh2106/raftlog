package raft

import "fmt"

// This file implements log compaction (paper §7): application-initiated
// snapshots and the InstallSnapshot RPC (MsgSnap).

// Compact records a snapshot of the application state as of index, which
// must already have been delivered via Ready.CommittedEntries (and applied).
// Log entries up to index are discarded. data is the serialized state
// machine.
func (r *RawNode) Compact(index uint64, data []byte) error {
	if r.err != nil {
		return r.err
	}
	if index <= r.log.snapIndex {
		return nil
	}
	if index > r.log.applied {
		return fmt.Errorf("raft: compact to %d beyond applied index %d", index, r.log.applied)
	}
	term, ok := r.log.term(index)
	if !ok {
		return fmt.Errorf("raft: compact to %d: %w", index, ErrCompacted)
	}
	members, _, err := r.membershipAt(index)
	if err != nil {
		return err
	}
	snap := Snapshot{Meta: SnapshotMeta{Index: index, Term: term, Membership: members}, Data: data}
	if err := r.flush(); err != nil {
		r.fail(err)
		return err
	}
	if err := r.storage.SaveSnapshot(snap); err != nil {
		err = fmt.Errorf("raft: save snapshot: %w", err)
		r.fail(err)
		return err
	}
	r.log.compact(index, term)
	r.snapshot = &snap
	r.logger.Debug("compacted log", "index", index, "term", term)
	return nil
}

// SnapshotIndex returns the index covered by the latest snapshot.
func (r *RawNode) SnapshotIndex() uint64 { return r.log.snapIndex }

func (r *RawNode) sendSnapshot(to NodeID, pr *progress) bool {
	if r.snapshot == nil {
		r.logger.Error("need snapshot for follower but none exists", "to", to)
		return false
	}
	pr.becomeSnapshot(r.snapshot.Meta.Index)
	r.logger.Debug("sending snapshot", "to", to, "index", r.snapshot.Meta.Index)
	r.send(Message{To: to, Type: MsgSnap, Snapshot: r.snapshot})
	return true
}

// handleSnapshot is the InstallSnapshot receiver.
func (r *RawNode) handleSnapshot(m Message) {
	s := m.Snapshot
	if s == nil {
		return
	}
	meta := s.Meta
	switch {
	case meta.Index <= r.log.commit:
		// Old or duplicate snapshot: we already have everything it covers.
		r.send(Message{To: m.From, Type: MsgSnapResp, MatchIndex: r.log.commit})
		return
	case r.log.matchTerm(meta.Index, meta.Term):
		// Our log already contains the snapshot's last entry, so it
		// contains everything before it too (Log Matching). Keep the log
		// and just fast-forward the commit index (§7, step 6).
		r.log.commit = meta.Index
		r.send(Message{To: m.From, Type: MsgSnapResp, MatchIndex: meta.Index})
		return
	}
	// Discard the entire log and install the snapshot (§7, step 7).
	if err := r.flush(); err != nil {
		r.fail(err)
		return
	}
	if err := r.storage.SaveSnapshot(*s); err != nil {
		r.fail(fmt.Errorf("raft: save snapshot: %w", err))
		return
	}
	r.log.restore(meta)
	r.snapshot = s
	r.pendingSnapshot = s
	r.unstableFrom = meta.Index + 1
	r.setMembers(meta.Membership, meta.Index)
	r.logger.Info("installed snapshot", "index", meta.Index, "term", meta.Term, "from", m.From)
	r.send(Message{To: m.From, Type: MsgSnapResp, MatchIndex: meta.Index})
}

func (r *RawNode) handleSnapshotResponse(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	pr.recentActive = true
	if pr.state != stateSnapshot {
		return
	}
	updated := !m.Reject && pr.maybeUpdate(m.MatchIndex)
	pr.becomeProbe()
	if updated && r.maybeCommit() {
		r.bcastAppend()
		r.maybeStepDownAfterRemoval()
		return
	}
	r.sendAppend(m.From, true)
}
