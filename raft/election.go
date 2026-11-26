package raft

// This file implements leader election (paper §5.2, §5.4.1) and the
// pre-vote / check-quorum extensions (dissertation §9.6, §6.2).

func (r *RawNode) promotable() bool { return r.members.Contains(r.id) }

// inLease reports whether this server has heard from a leader within the
// last election timeout. Only meaningful with CheckQuorum, which guarantees a
// leader that has lost its quorum steps down.
func (r *RawNode) inLease() bool {
	return r.cfg.CheckQuorum && r.lead != None && r.electionElapsed < r.cfg.ElectionTick
}

func (r *RawNode) resetRandomizedElectionTimeout() {
	r.randomizedElectionTimeout = r.cfg.ElectionTick + r.rng.Intn(r.cfg.ElectionTick)
}

// reset clears per-term volatile state.
func (r *RawNode) reset() {
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.resetRandomizedElectionTimeout()
	r.votes = make(map[NodeID]bool)
	r.prs = nil
	r.needBroadcast = false
	r.readAcks = nil
	for _, req := range r.pendingReads {
		r.droppedReads = append(r.droppedReads, req.ctx)
	}
	r.pendingReads = nil
}

func (r *RawNode) becomeFollower(term uint64, lead NodeID) {
	if term > r.term {
		r.term = term
		r.vote = None
		r.hsDirty = true
	}
	if r.role != Follower {
		r.logger.Debug("became follower", "term", r.term, "leader", lead)
	}
	r.role = Follower
	r.reset()
	r.lead = lead
}

func (r *RawNode) becomePreCandidate() {
	r.role = PreCandidate
	r.reset()
	r.lead = None
	r.logger.Debug("became pre-candidate", "term", r.term)
}

func (r *RawNode) becomeCandidate() {
	r.role = Candidate
	r.reset()
	r.lead = None
	r.term++
	r.vote = r.id
	r.hsDirty = true
	r.logger.Debug("became candidate", "term", r.term)
}

func (r *RawNode) becomeLeader() {
	r.role = Leader
	r.reset()
	r.lead = r.id
	r.prs = make(map[NodeID]*progress, len(r.members))
	r.readAcks = make(map[NodeID]uint64, len(r.members))
	for _, id := range r.peerIDs() {
		r.prs[id] = &progress{next: r.log.lastIndex() + 1}
	}
	r.logger.Info("became leader", "term", r.term, "last_index", r.log.lastIndex())
	// Commit a no-op from the new term (§8): it lets the leader learn the
	// commit index (Figure 8 rule) and unblocks ReadIndex.
	r.appendEntry(Entry{Type: EntryNoop})
	r.bcastAppend()
	r.needBroadcast = false
}

func (r *RawNode) tickElection() {
	r.electionElapsed++
	if r.promotable() && r.electionElapsed >= r.randomizedElectionTimeout {
		r.campaign(r.cfg.PreVote)
	}
}

func (r *RawNode) tickLeader() {
	r.heartbeatElapsed++
	r.electionElapsed++
	if r.electionElapsed >= r.cfg.ElectionTick {
		r.electionElapsed = 0
		if r.cfg.CheckQuorum {
			if !r.quorumActive() {
				r.logger.Info("stepping down: quorum inactive", "term", r.term)
				r.becomeFollower(r.term, None)
				return
			}
			for _, pr := range r.prs {
				pr.recentActive = false
			}
		}
	}
	for _, id := range r.peerIDs() {
		pr := r.prs[id]
		if pr.state == stateSnapshot {
			// The snapshot (or its reply) may have been lost; fall back
			// to probing, which resends it if still needed.
			if pr.snapshotWait++; pr.snapshotWait >= r.cfg.ElectionTick {
				pr.becomeProbe()
			}
		}
	}
	if r.heartbeatElapsed >= r.cfg.HeartbeatTick {
		r.heartbeatElapsed = 0
		r.bcastHeartbeat()
	}
}

func (r *RawNode) quorumActive() bool {
	active := 0
	for _, m := range r.members {
		if m.ID == r.id {
			active++
		} else if pr := r.prs[m.ID]; pr != nil && pr.recentActive {
			active++
		}
	}
	return active >= r.members.Quorum()
}

// campaign starts a (pre-)election.
func (r *RawNode) campaign(pre bool) {
	if !r.promotable() {
		return
	}
	var term uint64
	var typ MsgType
	if pre {
		r.becomePreCandidate()
		term, typ = r.term+1, MsgPreVote
	} else {
		r.becomeCandidate()
		term, typ = r.term, MsgVote
	}
	r.votes[r.id] = true
	if r.tallyVotes(pre) {
		return
	}
	for _, id := range r.peerIDs() {
		r.send(Message{To: id, Type: typ, Term: term,
			LastLogIndex: r.log.lastIndex(), LastLogTerm: r.log.lastTerm()})
	}
}

// tallyVotes acts on the votes received so far and reports whether the
// (pre-)election concluded.
func (r *RawNode) tallyVotes(pre bool) bool {
	granted, rejected := 0, 0
	for _, m := range r.members {
		if v, ok := r.votes[m.ID]; ok {
			if v {
				granted++
			} else {
				rejected++
			}
		}
	}
	q := r.members.Quorum()
	switch {
	case granted >= q:
		if pre {
			r.campaign(false)
		} else {
			r.becomeLeader()
		}
		return true
	case rejected >= q:
		r.becomeFollower(r.term, None)
		return true
	}
	return false
}

// handleVoteRequest implements the RequestVote receiver rules (Figure 2)
// for both real votes and pre-votes.
func (r *RawNode) handleVoteRequest(m Message) {
	respType := MsgVoteResp
	if m.Type == MsgPreVote {
		respType = MsgPreVoteResp
	}
	// We can vote for m.From if we already did, or if we have not voted
	// and do not know of a leader in this term. A pre-vote for a future
	// term is always allowed (it does not consume our vote).
	canVote := r.vote == m.From ||
		(r.vote == None && r.lead == None) ||
		(m.Type == MsgPreVote && m.Term > r.term)
	if canVote && r.log.isUpToDate(m.LastLogIndex, m.LastLogTerm) {
		r.send(Message{To: m.From, Type: respType, Term: m.Term})
		if m.Type == MsgVote {
			r.electionElapsed = 0
			r.vote = m.From
			r.hsDirty = true
		}
		return
	}
	r.send(Message{To: m.From, Type: respType, Reject: true})
}

func (r *RawNode) stepCandidate(m Message) {
	switch m.Type {
	case MsgApp, MsgHeartbeat, MsgSnap:
		// A leader exists for our term (m.Term == r.term here).
		r.becomeFollower(m.Term, m.From)
		r.stepFollower(m)
	case MsgVoteResp:
		if r.role == Candidate {
			r.recordVote(m, false)
		}
	case MsgPreVoteResp:
		if r.role == PreCandidate {
			r.recordVote(m, true)
		}
	}
}

func (r *RawNode) recordVote(m Message, pre bool) {
	if !r.members.Contains(m.From) {
		return
	}
	if _, seen := r.votes[m.From]; !seen {
		r.votes[m.From] = !m.Reject
	}
	r.tallyVotes(pre)
}
