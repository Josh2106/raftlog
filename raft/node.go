package raft

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// NodeConfig configures a Node.
type NodeConfig struct {
	Config
	// TickInterval is the wall-clock duration of one Raft tick. With the
	// default ElectionTick of 10, the default of 50ms gives election
	// timeouts of 500ms-1s.
	TickInterval time.Duration
	// SnapshotThreshold triggers a snapshot whenever this many entries
	// have been applied since the last one. Zero disables snapshots.
	SnapshotThreshold uint64
	// StateMachine is the application. Required.
	StateMachine StateMachine
	// Transport sends messages to peers. Required.
	Transport Transport
}

// ErrResultUnknown is returned to a proposer whose entry was superseded by
// a snapshot before this server could observe its result. The command may or
// may not have been applied.
var ErrResultUnknown = errors.New("raft: proposal outcome unknown (superseded by snapshot)")

// Node runs a RawNode in its own goroutine and provides a blocking,
// goroutine-safe API.
type Node struct {
	cfg NodeConfig
	rn  *RawNode
	sm  StateMachine
	tr  Transport
	log *slog.Logger

	recvc   chan Message
	propc   chan *proposal
	readc   chan *readWaiter
	statusc chan chan Status
	stopc   chan struct{}
	done    chan struct{}

	stopOnce sync.Once
	errMu    sync.Mutex
	err      error

	// State owned by the run goroutine.
	waiters      map[uint64]*proposal
	reads        map[uint64]*readWaiter
	readsByIndex []*readWaiter // confirmed, waiting for applied >= index
	nextReadCtx  uint64
	applied      uint64

	// Published for lock-free readers.
	soft    atomic.Pointer[SoftState]
	members atomic.Pointer[Membership]

	metrics Metrics
}

type proposal struct {
	data  []byte
	conf  *ConfChange
	term  uint64
	index uint64
	done  chan result
}

type result struct {
	value any
	err   error
}

type readWaiter struct {
	index uint64
	done  chan error
}

// Metrics are monotonically increasing counters describing a Node.
type Metrics struct {
	ProposalsTotal     atomic.Uint64
	ProposalsFailed    atomic.Uint64
	EntriesApplied     atomic.Uint64
	ReadIndexTotal     atomic.Uint64
	ReadIndexFailed    atomic.Uint64
	MessagesSent       atomic.Uint64
	MessagesReceived   atomic.Uint64
	LeaderChanges      atomic.Uint64
	TermChanges        atomic.Uint64
	SnapshotsTaken     atomic.Uint64
	SnapshotsInstalled atomic.Uint64
}

// StartNode creates a Node from cfg (restoring persisted state) and starts
// its goroutine. Call Stop to shut it down.
func StartNode(cfg NodeConfig) (*Node, error) {
	if cfg.StateMachine == nil || cfg.Transport == nil {
		return nil, errors.New("raft: StartNode: StateMachine and Transport are required")
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = 50 * time.Millisecond
	}
	rn, err := NewRawNode(cfg.Config)
	if err != nil {
		return nil, err
	}
	n := &Node{
		cfg:     cfg,
		rn:      rn,
		sm:      cfg.StateMachine,
		tr:      cfg.Transport,
		log:     rn.logger,
		recvc:   make(chan Message, 1024),
		propc:   make(chan *proposal, 256),
		readc:   make(chan *readWaiter, 256),
		statusc: make(chan chan Status),
		stopc:   make(chan struct{}),
		done:    make(chan struct{}),
		waiters: make(map[uint64]*proposal),
		reads:   make(map[uint64]*readWaiter),
	}
	n.publish(rn.SoftState(), rn.Members())
	// Apply any snapshot found on disk before serving.
	if err := n.processReady(); err != nil {
		return nil, err
	}
	go n.run()
	return n, nil
}

// Stop shuts the node down and waits for its goroutine to exit. Pending
// requests fail with ErrStopped. Stop does not close the Storage.
func (n *Node) Stop() {
	n.stopOnce.Do(func() { close(n.stopc) })
	<-n.done
}

// Done is closed when the node's goroutine has exited (after Stop or a
// fatal storage error).
func (n *Node) Done() <-chan struct{} { return n.done }

// Err returns the error that stopped the node, or nil while it runs.
func (n *Node) Err() error {
	n.errMu.Lock()
	defer n.errMu.Unlock()
	return n.err
}

// ID returns the node's ID.
func (n *Node) ID() NodeID { return n.cfg.ID }

// SoftState returns the most recently observed term, role and leader.
func (n *Node) SoftState() SoftState { return *n.soft.Load() }

// Members returns the most recently observed configuration.
func (n *Node) Members() Membership { return *n.members.Load() }

// Metrics returns the node's counters.
func (n *Node) Metrics() *Metrics { return &n.metrics }

// Step delivers a message received from a peer.
func (n *Node) Step(ctx context.Context, m Message) error {
	select {
	case n.recvc <- m:
		n.metrics.MessagesReceived.Add(1)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return n.stoppedErr()
	}
}

// Propose replicates data and waits until it has been committed and applied
// locally, returning the StateMachine's result. On a non-leader it fails
// fast with a *NotLeaderError.
//
// If ctx expires, the proposal may still commit later; callers that retry
// should make commands idempotent (package kv deduplicates by client ID and
// sequence number).
func (n *Node) Propose(ctx context.Context, data []byte) (any, error) {
	return n.propose(ctx, &proposal{data: data})
}

// AddMember adds a voting member and waits for the change to be applied.
func (n *Node) AddMember(ctx context.Context, id NodeID, addr string) error {
	_, err := n.propose(ctx, &proposal{conf: &ConfChange{Type: AddNode, NodeID: id, Addr: addr}})
	return err
}

// RemoveMember removes a voting member and waits for the change to be
// applied.
func (n *Node) RemoveMember(ctx context.Context, id NodeID) error {
	_, err := n.propose(ctx, &proposal{conf: &ConfChange{Type: RemoveNode, NodeID: id}})
	return err
}

func (n *Node) propose(ctx context.Context, p *proposal) (any, error) {
	p.done = make(chan result, 1)
	n.metrics.ProposalsTotal.Add(1)
	select {
	case n.propc <- p:
	case <-ctx.Done():
		n.metrics.ProposalsFailed.Add(1)
		return nil, ctx.Err()
	case <-n.done:
		return nil, n.stoppedErr()
	}
	select {
	case r := <-p.done:
		if r.err != nil {
			n.metrics.ProposalsFailed.Add(1)
		}
		return r.value, r.err
	case <-ctx.Done():
		n.metrics.ProposalsFailed.Add(1)
		return nil, ctx.Err()
	case <-n.done:
		return nil, n.stoppedErr()
	}
}

// ReadIndex blocks until it is safe to serve a linearizable read from the
// local state machine: the cluster has confirmed this node is still leader
// and the state machine has applied every entry committed before the call.
// Only the leader can serve reads.
func (n *Node) ReadIndex(ctx context.Context) error {
	w := &readWaiter{done: make(chan error, 1)}
	n.metrics.ReadIndexTotal.Add(1)
	select {
	case n.readc <- w:
	case <-ctx.Done():
		n.metrics.ReadIndexFailed.Add(1)
		return ctx.Err()
	case <-n.done:
		return n.stoppedErr()
	}
	select {
	case err := <-w.done:
		if err != nil {
			n.metrics.ReadIndexFailed.Add(1)
		}
		return err
	case <-ctx.Done():
		n.metrics.ReadIndexFailed.Add(1)
		return ctx.Err()
	case <-n.done:
		return n.stoppedErr()
	}
}

// Status returns the current Raft status.
func (n *Node) Status(ctx context.Context) (Status, error) {
	c := make(chan Status, 1)
	select {
	case n.statusc <- c:
	case <-ctx.Done():
		return Status{}, ctx.Err()
	case <-n.done:
		return Status{}, n.stoppedErr()
	}
	select {
	case s := <-c:
		return s, nil
	case <-ctx.Done():
		return Status{}, ctx.Err()
	}
}

func (n *Node) stoppedErr() error {
	if err := n.Err(); err != nil && !errors.Is(err, ErrStopped) {
		return fmt.Errorf("%w: %w", ErrStopped, err)
	}
	return ErrStopped
}

func (n *Node) run() {
	defer close(n.done)
	ticker := time.NewTicker(n.cfg.TickInterval)
	defer ticker.Stop()
	for {
		var err error
		select {
		case <-n.stopc:
			n.shutdown(ErrStopped)
			return
		case <-ticker.C:
			err = n.rn.Tick()
		case m := <-n.recvc:
			err = n.rn.Step(m)
		case p := <-n.propc:
			n.handleProposal(p)
		case w := <-n.readc:
			n.handleRead(w)
		case c := <-n.statusc:
			s := n.rn.Status()
			s.Applied = n.applied
			c <- s
		}
		if err == nil {
			err = n.drain()
		}
		if err == nil {
			err = n.processReady()
		}
		if err != nil {
			n.log.Error("raft node stopping on fatal error", "err", err)
			n.shutdown(err)
			return
		}
	}
}

// drain handles further queued input without blocking, so that many
// messages and proposals share one Ready, and therefore one fsync (group
// commit).
func (n *Node) drain() error {
	for i := 0; i < 256; i++ {
		select {
		case m := <-n.recvc:
			if err := n.rn.Step(m); err != nil {
				return err
			}
		case p := <-n.propc:
			n.handleProposal(p)
		case w := <-n.readc:
			n.handleRead(w)
		default:
			return nil
		}
	}
	return nil
}

func (n *Node) handleProposal(p *proposal) {
	var err error
	if p.conf != nil {
		p.index, p.term, err = n.rn.ProposeConfChange(*p.conf)
	} else {
		p.index, p.term, err = n.rn.Propose(p.data)
	}
	if err != nil {
		p.done <- result{err: err}
		return
	}
	if old, ok := n.waiters[p.index]; ok {
		// An earlier proposal at this index was truncated by a later
		// leader before we observed it being applied.
		old.done <- result{err: ErrProposalDropped}
	}
	n.waiters[p.index] = p
}

func (n *Node) handleRead(w *readWaiter) {
	n.nextReadCtx++
	if err := n.rn.ReadIndex(n.nextReadCtx); err != nil {
		w.done <- err
		return
	}
	n.reads[n.nextReadCtx] = w
}

func (n *Node) processReady() error {
	if !n.rn.HasReady() {
		return nil
	}
	rd, err := n.rn.Ready()
	if err != nil {
		return err
	}
	if rd.Membership != nil {
		n.tr.SetMembership(rd.Membership)
	}
	if len(rd.Messages) > 0 {
		n.tr.Send(rd.Messages)
		n.metrics.MessagesSent.Add(uint64(len(rd.Messages)))
	}
	prev := n.SoftState()
	if rd.SoftState != prev || rd.Membership != nil {
		if rd.SoftState.Lead != prev.Lead {
			n.metrics.LeaderChanges.Add(1)
			n.log.Info("leader changed", "term", rd.SoftState.Term, "leader", rd.SoftState.Lead, "role", rd.SoftState.Role)
		}
		if rd.SoftState.Term != prev.Term {
			n.metrics.TermChanges.Add(1)
		}
		members := n.Members()
		if rd.Membership != nil {
			members = rd.Membership
		}
		n.publish(rd.SoftState, members)
	}

	if rd.Snapshot != nil {
		if err := n.sm.Restore(rd.Snapshot.Data); err != nil {
			return fmt.Errorf("raft: restore snapshot: %w", err)
		}
		n.applied = rd.Snapshot.Meta.Index
		n.metrics.SnapshotsInstalled.Add(1)
		for idx, p := range n.waiters {
			if idx <= n.applied {
				p.done <- result{err: ErrResultUnknown}
				delete(n.waiters, idx)
			}
		}
	}
	for _, e := range rd.CommittedEntries {
		var res any
		if e.Type == EntryNormal {
			res = n.sm.Apply(e)
		}
		n.applied = e.Index
		n.metrics.EntriesApplied.Add(1)
		if p, ok := n.waiters[e.Index]; ok {
			delete(n.waiters, e.Index)
			if p.term == e.Term {
				p.done <- result{value: res}
			} else {
				p.done <- result{err: ErrProposalDropped}
			}
		}
	}

	for _, ctx := range rd.DroppedReads {
		if w, ok := n.reads[ctx]; ok {
			delete(n.reads, ctx)
			w.done <- ErrLeadershipLost
		}
	}
	for _, rs := range rd.ReadStates {
		if w, ok := n.reads[rs.Ctx]; ok {
			delete(n.reads, rs.Ctx)
			w.index = rs.Index
			n.readsByIndex = append(n.readsByIndex, w)
		}
	}
	kept := n.readsByIndex[:0]
	for _, w := range n.readsByIndex {
		if w.index <= n.applied {
			w.done <- nil
		} else {
			kept = append(kept, w)
		}
	}
	n.readsByIndex = kept

	if t := n.cfg.SnapshotThreshold; t > 0 && n.applied >= n.rn.SnapshotIndex()+t {
		data, err := n.sm.Snapshot()
		if err != nil {
			return fmt.Errorf("raft: take snapshot: %w", err)
		}
		if err := n.rn.Compact(n.applied, data); err != nil {
			return err
		}
		n.metrics.SnapshotsTaken.Add(1)
		n.log.Debug("snapshot taken", "index", n.applied, "bytes", len(data))
	}
	return nil
}

func (n *Node) publish(s SoftState, m Membership) {
	n.soft.Store(&s)
	n.members.Store(&m)
}

// shutdown fails every outstanding request with err.
func (n *Node) shutdown(err error) {
	n.errMu.Lock()
	n.err = err
	n.errMu.Unlock()
	for idx, p := range n.waiters {
		p.done <- result{err: err}
		delete(n.waiters, idx)
	}
	for ctx, w := range n.reads {
		w.done <- err
		delete(n.reads, ctx)
	}
	for _, w := range n.readsByIndex {
		w.done <- err
	}
	n.readsByIndex = nil
	// Fail anything still queued.
	for {
		select {
		case p := <-n.propc:
			p.done <- result{err: err}
		case w := <-n.readc:
			w.done <- err
		default:
			return
		}
	}
}
