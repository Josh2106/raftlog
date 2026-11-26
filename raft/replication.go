package raft

import "slices"

// This file implements log replication (paper §5.3) and commitment (§5.4.2).

// bcastAppend sends AppendEntries to every follower. Followers that have
// entries in flight only receive new entries; idle followers receive an
// empty MsgApp, which carries the latest commit index or acts as a probe.
func (r *RawNode) bcastAppend() {
	for _, id := range r.peerIDs() {
		r.sendAppends(id, true)
	}
}

// sendAppends sends up to MaxInflightMsgs MsgApps to a follower in
// replicate state, or a single probe otherwise.
func (r *RawNode) sendAppends(to NodeID, allowEmpty bool) {
	pr := r.prs[to]
	if pr == nil {
		return
	}
	// An empty MsgApp to a follower with unacknowledged entries in flight
	// would fail the consistency check if it overtook them, so only send
	// one when the follower is idle.
	empty := allowEmpty && !(pr.state == stateReplicate && pr.next-1 > pr.match)
	if !r.sendAppend(to, empty) {
		return
	}
	for i := 1; i < r.cfg.MaxInflightMsgs && pr.state == stateReplicate; i++ {
		if !r.sendAppend(to, false) {
			return
		}
	}
}

// sendAppend sends one MsgApp (or a snapshot if the needed entries were
// compacted). It reports whether a message was sent.
func (r *RawNode) sendAppend(to NodeID, allowEmpty bool) bool {
	pr := r.prs[to]
	if pr == nil || pr.isPaused() {
		return false
	}
	if pr.next > r.log.lastIndex()+1 {
		pr.next = r.log.lastIndex() + 1
	}
	prev := pr.next - 1
	prevTerm, ok := r.log.term(prev)
	if !ok {
		return r.sendSnapshot(to, pr)
	}
	hi := min(r.log.lastIndex()+1, pr.next+uint64(r.cfg.MaxEntriesPerMsg))
	ents := r.log.slice(pr.next, hi)
	if len(ents) == 0 && !allowEmpty {
		return false
	}
	r.send(Message{To: to, Type: MsgApp, PrevLogIndex: prev, PrevLogTerm: prevTerm,
		Entries: ents, Commit: r.log.commit})
	switch pr.state {
	case stateReplicate:
		if n := len(ents); n > 0 {
			pr.next = ents[n-1].Index + 1 // optimistic pipelining
		}
	case stateProbe:
		pr.paused = true
	}
	return true
}

func (r *RawNode) bcastHeartbeat() {
	for _, id := range r.peerIDs() {
		pr := r.prs[id]
		// Never tell a follower to commit beyond what it is known to
		// store: its log past Match may still diverge from ours.
		r.send(Message{To: id, Type: MsgHeartbeat, Commit: min(pr.match, r.log.commit), Seq: r.readSeq})
	}
}

// handleAppend is the AppendEntries receiver (Figure 2).
func (r *RawNode) handleAppend(m Message) {
	prev, prevTerm, ents := m.PrevLogIndex, m.PrevLogTerm, m.Entries
	if prev < r.log.snapIndex {
		// The prefix up to snapIndex is committed and therefore identical
		// to the leader's; skip the part of the message it covers.
		skip := r.log.snapIndex - prev
		if uint64(len(ents)) <= skip {
			r.send(Message{To: m.From, Type: MsgAppResp, MatchIndex: r.log.commit})
			return
		}
		ents = ents[skip:]
		prev, prevTerm = r.log.snapIndex, r.log.snapTerm
	}

	if !r.log.matchTerm(prev, prevTerm) {
		resp := Message{To: m.From, Type: MsgAppResp, Reject: true, PrevLogIndex: m.PrevLogIndex}
		if prev > r.log.lastIndex() {
			// Our log is too short: tell the leader where it ends.
			resp.ConflictIndex = r.log.lastIndex() + 1
		} else {
			// Conflicting term: report it and the first index we hold
			// for it, so the leader can skip the whole term at once.
			resp.ConflictTerm, _ = r.log.term(prev)
			resp.ConflictIndex = r.log.firstIndexOfTerm(prev)
		}
		r.send(resp)
		return
	}

	oldLast := r.log.lastIndex()
	first, err := r.log.maybeAppend(ents)
	if err != nil {
		r.fail(err)
		return
	}
	if first > 0 {
		r.markUnstable(first)
		if first <= oldLast || containsConfig(ents) {
			if err := r.reloadMembership(); err != nil {
				r.fail(err)
				return
			}
		}
	}
	// Figure 2: commitIndex = min(leaderCommit, index of last NEW entry).
	// Using our own lastIndex instead would be unsafe: entries past
	// lastNew may be stale leftovers that the leader has not checked.
	lastNew := prev + uint64(len(ents))
	if c := min(m.Commit, lastNew); c > r.log.commit {
		r.log.commit = c
	}
	r.send(Message{To: m.From, Type: MsgAppResp, MatchIndex: lastNew})
}

func containsConfig(ents []Entry) bool {
	return slices.ContainsFunc(ents, func(e Entry) bool { return e.Type == EntryConfig })
}

func (r *RawNode) handleHeartbeat(m Message) {
	if c := min(m.Commit, r.log.lastIndex()); c > r.log.commit {
		r.log.commit = c
	}
	r.send(Message{To: m.From, Type: MsgHeartbeatResp, Seq: m.Seq})
}

func (r *RawNode) handleAppendResponse(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	pr.recentActive = true

	if m.Reject {
		if m.PrevLogIndex <= pr.match {
			return // stale: we already know the follower matches further
		}
		if pr.state == stateProbe && m.PrevLogIndex != pr.next-1 {
			return // stale reply to an earlier probe
		}
		if pr.state == stateSnapshot {
			return
		}
		next := r.nextFromConflict(m)
		// Never go below Match+1 and always make progress past the
		// rejected index.
		next = max(min(next, m.PrevLogIndex), pr.match+1)
		r.logger.Debug("append rejected", "from", m.From, "rejected", m.PrevLogIndex, "next", next)
		pr.state = stateProbe
		pr.paused = false
		pr.next = next
		r.sendAppend(m.From, true)
		return
	}

	if pr.maybeUpdate(m.MatchIndex) {
		switch {
		case pr.state == stateProbe:
			pr.becomeReplicate()
		case pr.state == stateSnapshot && pr.match >= pr.pendingSnapshot:
			pr.becomeReplicate()
		}
		if r.maybeCommit() {
			r.bcastAppend()
			r.maybeStepDownAfterRemoval()
			return
		}
	} else if pr.state == stateProbe {
		pr.paused = false
	}
	r.sendAppends(m.From, false)
}

// nextFromConflict computes nextIndex from a rejection's conflict hint, as
// suggested in §5.3: if the leader has entries from ConflictTerm, retry just
// after its last one; otherwise skip the follower's whole conflicting term.
func (r *RawNode) nextFromConflict(m Message) uint64 {
	if m.ConflictTerm != 0 {
		if i := r.log.lastIndexOfTerm(m.ConflictTerm, m.PrevLogIndex); i > 0 {
			return i + 1
		}
	}
	return max(m.ConflictIndex, 1)
}

func (r *RawNode) handleHeartbeatResponse(m Message) {
	pr := r.prs[m.From]
	if pr == nil {
		return
	}
	pr.recentActive = true
	if pr.state == stateProbe {
		pr.paused = false
	}
	if m.Seq > r.readAcks[m.From] {
		r.readAcks[m.From] = m.Seq
		r.advanceReads()
	}
	stalled := pr.match == pr.heartbeatMatch
	pr.heartbeatMatch = pr.match
	if pr.match >= r.log.lastIndex() && pr.state != stateProbe {
		return
	}
	if pr.state == stateReplicate && stalled && pr.next > r.log.lastIndex() {
		// Everything was sent, nothing new was acknowledged for a whole
		// heartbeat interval: the last MsgApp(s) were lost and no later
		// append will trigger a rejection. Fall back to probing, which
		// resends from Match+1.
		pr.becomeProbe()
	}
	r.sendAppend(m.From, pr.state == stateProbe)
}

// maybeCommit advances commitIndex to the highest index stored on a
// majority, but only if that entry is from the current term. Entries from
// earlier terms are committed indirectly (§5.4.2, Figure 8): counting
// replicas of an old-term entry is not enough, because a future leader that
// lacks it could still overwrite it.
func (r *RawNode) maybeCommit() bool {
	if r.role != Leader || len(r.members) == 0 {
		return false
	}
	matches := make([]uint64, 0, len(r.members))
	for _, m := range r.members {
		if m.ID == r.id {
			matches = append(matches, r.log.lastIndex())
		} else if pr := r.prs[m.ID]; pr != nil {
			matches = append(matches, pr.match)
		} else {
			matches = append(matches, 0)
		}
	}
	slices.Sort(matches)
	slices.Reverse(matches)
	n := matches[r.members.Quorum()-1]
	if n <= r.log.commit {
		return false
	}
	if t, _ := r.log.term(n); t != r.term {
		return false
	}
	r.log.commit = n
	r.onCommitInTerm()
	return true
}

// committedInTerm reports whether the leader has committed an entry from its
// own term, which is when it knows the true cluster commit index.
func (r *RawNode) committedInTerm() bool {
	t, _ := r.log.term(r.log.commit)
	return t == r.term
}
