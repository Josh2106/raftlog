package raft

import (
	"encoding/json"
	"fmt"
)

// This file implements single-server membership changes (dissertation
// §4.1). Each EntryConfig carries the complete new membership, which differs
// from the previous one by exactly one server. Because any two majorities of
// configurations that differ by one server overlap, no joint consensus phase
// is needed, provided that:
//
//   - a server uses the latest configuration in its log, committed or not;
//   - a leader starts at most one change at a time (the previous one must
//     be committed first); and
//   - a leader only starts a change after committing an entry in its own
//     term (the fix for the bug described on the raft-dev list in 2015).
//
// Joint consensus (§6 of the paper) is NOT implemented.

// ProposeConfChange proposes adding or removing one voting member. It returns
// the index and term of the configuration entry.
func (r *RawNode) ProposeConfChange(cc ConfChange) (index, term uint64, err error) {
	if r.err != nil {
		return 0, 0, r.err
	}
	if r.role != Leader {
		return 0, 0, r.notLeader()
	}
	if !r.committedInTerm() {
		return 0, 0, ErrNotReady
	}
	if r.membersIndex > r.log.commit {
		return 0, 0, ErrConfChangeInProgress
	}
	var next Membership
	switch cc.Type {
	case AddNode:
		if cc.NodeID == None || r.members.Contains(cc.NodeID) {
			return 0, 0, fmt.Errorf("%w: node %d is already a member", ErrInvalidConfChange, cc.NodeID)
		}
		next = r.members.With(Member{ID: cc.NodeID, Addr: cc.Addr})
	case RemoveNode:
		if !r.members.Contains(cc.NodeID) {
			return 0, 0, fmt.Errorf("%w: node %d is not a member", ErrInvalidConfChange, cc.NodeID)
		}
		if len(r.members) == 1 {
			return 0, 0, fmt.Errorf("%w: cannot remove the last member", ErrInvalidConfChange)
		}
		next = r.members.Without(cc.NodeID)
	default:
		return 0, 0, fmt.Errorf("%w: unknown change type %d", ErrInvalidConfChange, cc.Type)
	}
	data, err := json.Marshal(next)
	if err != nil {
		return 0, 0, fmt.Errorf("raft: encode membership: %w", err)
	}
	e := r.appendEntry(Entry{Type: EntryConfig, Data: data})
	r.logger.Info("proposed membership change", "index", e.Index, "members", next.String())
	return e.Index, e.Term, r.err
}

// DecodeMembership decodes the payload of an EntryConfig entry.
func DecodeMembership(data []byte) (Membership, error) {
	var m Membership
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%w: decode membership: %v", ErrCorrupt, err)
	}
	return NewMembership(m...), nil
}

// reloadMembership recomputes the effective configuration from the log
// (latest EntryConfig) or, failing that, the snapshot.
func (r *RawNode) reloadMembership() error {
	m, idx, err := r.membershipAt(r.log.lastIndex())
	if err != nil {
		return err
	}
	r.setMembers(m, idx)
	return nil
}

// membershipAt returns the configuration in effect at index i.
func (r *RawNode) membershipAt(i uint64) (Membership, uint64, error) {
	for j := min(i, r.log.lastIndex()); j >= r.log.firstIndex(); j-- {
		if e := r.log.entry(j); e.Type == EntryConfig {
			m, err := DecodeMembership(e.Data)
			return m, j, err
		}
	}
	if r.snapshot != nil {
		return r.snapshot.Meta.Membership, r.snapshot.Meta.Index, nil
	}
	return nil, 0, nil
}

func (r *RawNode) setMembers(m Membership, index uint64) {
	if !r.members.Equal(m) {
		r.membersChanged = true
		r.logger.Info("membership changed", "index", index, "members", m.String())
	}
	r.members, r.membersIndex = m, index
	if r.role != Leader {
		return
	}
	for id := range r.prs {
		if !m.Contains(id) {
			delete(r.prs, id)
		}
	}
	for _, id := range r.peerIDs() {
		if r.prs[id] == nil {
			// New servers start in probe at the end of our log and are
			// presumed active so check-quorum gives them time to respond.
			r.prs[id] = &progress{next: r.log.lastIndex() + 1, recentActive: true}
		}
	}
}

// maybeStepDownAfterRemoval makes a leader that removed itself step down
// once the configuration without it has committed (dissertation §4.2.2).
func (r *RawNode) maybeStepDownAfterRemoval() {
	if r.role == Leader && !r.members.Contains(r.id) && r.log.commit >= r.membersIndex {
		r.logger.Info("stepping down: removed from configuration", "term", r.term)
		r.becomeFollower(r.term, None)
	}
}
