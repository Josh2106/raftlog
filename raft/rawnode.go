package raft

import (
	"fmt"
	"log/slog"
	"math/rand"
)

// RawNode is the deterministic Raft state machine for a single server.
//
// A RawNode is not safe for concurrent use. Drive it from one goroutine:
// call Tick at a fixed interval, Step for every received message, Propose /
// ReadIndex / ProposeConfChange for client requests, and Ready after any of
// these to collect output. Node does all of this for you.
type RawNode struct {
	cfg     Config
	id      NodeID
	storage Storage
	logger  *slog.Logger
	rng     *rand.Rand

	// Persistent state (mirrored in Storage).
	term uint64
	vote NodeID
	log  *raftLog

	// snapshot is the latest snapshot, kept in memory so it can be sent to
	// lagging followers.
	snapshot *Snapshot

	// Volatile state.
	role                      Role
	lead                      NodeID
	electionElapsed           int
	heartbeatElapsed          int
	randomizedElectionTimeout int
	votes                     map[NodeID]bool

	// members is the configuration defined by the latest EntryConfig in the
	// log (committed or not), or by the snapshot. membersIndex is the index
	// that defined it.
	members        Membership
	membersIndex   uint64
	membersChanged bool

	// Leader state.
	prs           map[NodeID]*progress
	needBroadcast bool
	readSeq       uint64
	readAcks      map[NodeID]uint64
	pendingReads  []*readRequest

	// Output buffers drained by Ready.
	msgs            []Message
	readStates      []ReadState
	droppedReads    []uint64
	pendingSnapshot *Snapshot

	// Persistence bookkeeping: entries from unstableFrom onward and the
	// HardState (if hsDirty) have not been written to Storage yet. They are
	// flushed at the start of Ready, before any message is released.
	unstableFrom uint64
	hsDirty      bool

	// err is sticky: once Storage fails, the node refuses further input.
	err error
}

// NewRawNode creates a RawNode, restoring any state found in cfg.Storage.
// If the storage holds a snapshot, the first Ready returns it so the
// application can restore its state machine.
func NewRawNode(cfg Config) (*RawNode, error) {
	if err := cfg.validateAndDefault(); err != nil {
		return nil, err
	}
	st, err := cfg.Storage.InitialState()
	if err != nil {
		return nil, fmt.Errorf("raft: load state: %w", err)
	}
	r := &RawNode{
		cfg:     cfg,
		id:      cfg.ID,
		storage: cfg.Storage,
		logger:  cfg.Logger.With("node", cfg.ID),
		rng:     rand.New(rand.NewSource(cfg.Seed)),
		term:    st.HardState.Term,
		vote:    st.HardState.Vote,
	}
	var meta *SnapshotMeta
	if st.Snapshot != nil {
		snap := *st.Snapshot
		r.snapshot = &snap
		r.pendingSnapshot = &snap
		meta = &snap.Meta
	}
	r.log = newRaftLog(meta, st.Entries)
	r.unstableFrom = r.log.lastIndex() + 1
	if err := r.reloadMembership(); err != nil {
		return nil, err
	}
	r.membersChanged = true
	r.becomeFollower(r.term, None)
	r.logger.Info("raft node started", "term", r.term, "last_index", r.log.lastIndex(),
		"snapshot_index", r.log.snapIndex, "members", r.members.String())
	return r, nil
}

// Ready is a batch of output from a RawNode. The caller must, in order:
//
//  1. Restore Snapshot into the state machine (if non-nil).
//  2. Apply CommittedEntries in order.
//  3. Send Messages (in any order; delivery may be unreliable).
//  4. Complete ReadStates once the state machine has applied Index.
//
// Persistence has already happened when Ready returns: Storage is written
// before any message is released, so Messages may be sent immediately.
type Ready struct {
	SoftState        SoftState
	Messages         []Message
	Snapshot         *Snapshot
	CommittedEntries []Entry
	ReadStates       []ReadState
	// DroppedReads lists ReadIndex contexts that will never complete
	// because this server lost leadership.
	DroppedReads []uint64
	// Membership is non-nil when the configuration changed since the last
	// Ready (including on startup), so transports can update peer
	// addresses.
	Membership Membership
}

// Ready flushes pending state to Storage and returns accumulated output.
func (r *RawNode) Ready() (Ready, error) {
	if r.err != nil {
		return Ready{}, r.err
	}
	if r.role == Leader && r.needBroadcast {
		r.needBroadcast = false
		for _, id := range r.peerIDs() {
			r.sendAppends(id, false)
		}
	}
	if err := r.flush(); err != nil {
		r.fail(err)
		return Ready{}, err
	}
	rd := Ready{
		SoftState:    r.softState(),
		Messages:     r.msgs,
		Snapshot:     r.pendingSnapshot,
		ReadStates:   r.readStates,
		DroppedReads: r.droppedReads,
	}
	if r.log.commit > r.log.applied {
		rd.CommittedEntries = r.log.slice(r.log.applied+1, r.log.commit+1)
		r.log.applied = r.log.commit
	}
	if r.membersChanged {
		rd.Membership = append(Membership{}, r.members...)
		r.membersChanged = false
	}
	r.msgs, r.readStates, r.droppedReads, r.pendingSnapshot = nil, nil, nil, nil
	return rd, nil
}

// HasReady reports whether Ready would return anything new.
func (r *RawNode) HasReady() bool {
	return len(r.msgs) > 0 || r.log.commit > r.log.applied || r.pendingSnapshot != nil ||
		len(r.readStates) > 0 || len(r.droppedReads) > 0 || r.membersChanged ||
		r.needBroadcast || r.hsDirty || r.unstableFrom <= r.log.lastIndex()
}

// Tick advances the logical clock by one tick.
func (r *RawNode) Tick() error {
	if r.err != nil {
		return r.err
	}
	if r.role == Leader {
		r.tickLeader()
	} else {
		r.tickElection()
	}
	return r.err
}

// Step processes a message received from a peer. Messages for other nodes
// or with a zero term are ignored.
func (r *RawNode) Step(m Message) error {
	if r.err != nil {
		return r.err
	}
	if m.To != r.id || m.Term == 0 {
		return nil
	}
	r.step(m)
	return r.err
}

// Propose appends a command to the leader's log. It returns the index and
// term the entry was assigned; the command is committed if and when an entry
// with that index and term is returned in Ready.CommittedEntries.
func (r *RawNode) Propose(data []byte) (index, term uint64, err error) {
	if r.err != nil {
		return 0, 0, r.err
	}
	if r.role != Leader {
		return 0, 0, r.notLeader()
	}
	e := r.appendEntry(Entry{Type: EntryNormal, Data: data})
	return e.Index, e.Term, r.err
}

// SoftState returns the current term, role and known leader.
func (r *RawNode) SoftState() SoftState { return r.softState() }

func (r *RawNode) softState() SoftState {
	return SoftState{Term: r.term, Role: r.role, Lead: r.lead}
}

// LastIndex returns the index of the last entry in the local log.
func (r *RawNode) LastIndex() uint64 { return r.log.lastIndex() }

// Term returns the term of the entry at index i, and whether it is known
// (not compacted, not beyond the end of the log).
func (r *RawNode) Term(i uint64) (uint64, bool) { return r.log.term(i) }

// Members returns the current configuration.
func (r *RawNode) Members() Membership { return append(Membership{}, r.members...) }

// Status describes a server's Raft state for monitoring.
type Status struct {
	ID            NodeID                    `json:"id"`
	Term          uint64                    `json:"term"`
	Role          Role                      `json:"role"`
	Lead          NodeID                    `json:"leader"`
	Vote          NodeID                    `json:"voted_for"`
	Commit        uint64                    `json:"commit_index"`
	Applied       uint64                    `json:"last_applied"`
	LastIndex     uint64                    `json:"last_index"`
	LastTerm      uint64                    `json:"last_term"`
	SnapshotIndex uint64                    `json:"snapshot_index"`
	Members       Membership                `json:"members"`
	Progress      map[NodeID]ProgressStatus `json:"progress,omitempty"`
}

// Status returns a snapshot of the node's state.
func (r *RawNode) Status() Status {
	s := Status{
		ID: r.id, Term: r.term, Role: r.role, Lead: r.lead, Vote: r.vote,
		Commit: r.log.commit, Applied: r.log.applied,
		LastIndex: r.log.lastIndex(), LastTerm: r.log.lastTerm(),
		SnapshotIndex: r.log.snapIndex, Members: r.Members(),
	}
	if r.role == Leader {
		s.Progress = make(map[NodeID]ProgressStatus, len(r.prs))
		for id, pr := range r.prs {
			s.Progress[id] = ProgressStatus{Match: pr.match, Next: pr.next, State: pr.state.String(), RecentActive: pr.recentActive}
		}
		if r.members.Contains(r.id) {
			s.Progress[r.id] = ProgressStatus{Match: r.log.lastIndex(), Next: r.log.lastIndex() + 1, State: "self", RecentActive: true}
		}
	}
	return s
}

// step dispatches a message after applying the term rules of Figure 2
// ("If RPC request or response contains term T > currentTerm: set
// currentTerm = T, convert to follower").
func (r *RawNode) step(m Message) {
	switch {
	case m.Term > r.term:
		if (m.Type == MsgVote || m.Type == MsgPreVote) && r.inLease() {
			// Leader stickiness (dissertation §4.2.3): we heard from a
			// current leader less than an election timeout ago, so this
			// candidate is probably partitioned or removed. Ignore it
			// without adopting its term.
			r.logger.Debug("ignoring vote request: in leader lease", "from", m.From, "term", m.Term)
			return
		}
		switch {
		case m.Type == MsgPreVote:
			// Pre-votes never change our term.
		case m.Type == MsgPreVoteResp && !m.Reject:
			// A granted pre-vote carries the term we would campaign
			// for, not the voter's term.
		default:
			lead := None
			if m.Type == MsgApp || m.Type == MsgHeartbeat || m.Type == MsgSnap {
				lead = m.From
			}
			r.becomeFollower(m.Term, lead)
		}
	case m.Term < r.term:
		switch m.Type {
		case MsgApp, MsgHeartbeat, MsgSnap:
			// A stale leader. Reply with our term so it steps down.
			r.send(Message{To: m.From, Type: MsgAppResp, Reject: true})
		case MsgPreVote:
			r.send(Message{To: m.From, Type: MsgPreVoteResp, Reject: true})
		}
		return
	}

	switch m.Type {
	case MsgVote, MsgPreVote:
		r.handleVoteRequest(m)
		return
	}
	switch r.role {
	case Leader:
		r.stepLeader(m)
	case Candidate, PreCandidate:
		r.stepCandidate(m)
	default:
		r.stepFollower(m)
	}
}

func (r *RawNode) stepFollower(m Message) {
	switch m.Type {
	case MsgApp, MsgHeartbeat, MsgSnap:
		r.electionElapsed = 0
		r.lead = m.From
		switch m.Type {
		case MsgApp:
			r.handleAppend(m)
		case MsgHeartbeat:
			r.handleHeartbeat(m)
		case MsgSnap:
			r.handleSnapshot(m)
		}
	}
}

func (r *RawNode) stepLeader(m Message) {
	switch m.Type {
	case MsgAppResp:
		r.handleAppendResponse(m)
	case MsgHeartbeatResp:
		r.handleHeartbeatResponse(m)
	case MsgSnapResp:
		r.handleSnapshotResponse(m)
	case MsgApp, MsgHeartbeat, MsgSnap:
		// Two leaders in one term would violate Election Safety.
		r.logger.Error("received leader message in own term", "msg", m.String())
	}
}

// send queues a message. Term defaults to the current term.
func (r *RawNode) send(m Message) {
	m.From = r.id
	if m.Term == 0 {
		m.Term = r.term
	}
	r.msgs = append(r.msgs, m)
}

// peerIDs returns the IDs of the other members, in ascending order.
func (r *RawNode) peerIDs() []NodeID {
	ids := make([]NodeID, 0, len(r.members))
	for _, m := range r.members {
		if m.ID != r.id {
			ids = append(ids, m.ID)
		}
	}
	return ids
}

func (r *RawNode) notLeader() error {
	return &NotLeaderError{Leader: r.lead, LeaderAddr: r.members.Addr(r.lead)}
}

// appendEntry appends a leader-generated entry and returns it with its
// index and term assigned.
func (r *RawNode) appendEntry(e Entry) Entry {
	e.Index = r.log.lastIndex() + 1
	e.Term = r.term
	r.log.append(e)
	if e.Type == EntryConfig {
		if err := r.reloadMembership(); err != nil {
			r.fail(err)
			return e
		}
	}
	r.needBroadcast = true
	// A single-member cluster commits on append.
	r.maybeCommit()
	return e
}

func (r *RawNode) markUnstable(from uint64) {
	if from < r.unstableFrom {
		r.unstableFrom = from
	}
}

// flush writes unsaved HardState and entries to Storage in one call.
func (r *RawNode) flush() error {
	var hs *HardState
	if r.hsDirty {
		hs = &HardState{Term: r.term, Vote: r.vote}
	}
	var ents []Entry
	if r.unstableFrom <= r.log.lastIndex() {
		ents = r.log.slice(max(r.unstableFrom, r.log.firstIndex()), r.log.lastIndex()+1)
	}
	if hs == nil && len(ents) == 0 {
		return nil
	}
	if err := r.storage.Save(hs, ents); err != nil {
		return fmt.Errorf("raft: persist state: %w", err)
	}
	r.hsDirty = false
	r.unstableFrom = r.log.lastIndex() + 1
	return nil
}

func (r *RawNode) fail(err error) {
	if r.err == nil {
		r.err = err
		r.logger.Error("raft node failed", "err", err)
	}
}
