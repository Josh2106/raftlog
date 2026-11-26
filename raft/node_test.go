package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"
)

// TestMain fails the package if any test leaks a goroutine.
func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// mapSM is a trivial StateMachine: commands are "key=value".
type mapSM struct {
	mu sync.Mutex
	m  map[string]string
}

func newMapSM() *mapSM { return &mapSM{m: map[string]string{}} }

func (s *mapSM) Apply(e Entry) any {
	var kv [2]string
	if err := json.Unmarshal(e.Data, &kv); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m[kv[0]] = kv[1]
	return kv[1]
}

func (s *mapSM) get(k string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[k]
	return v, ok
}

func (s *mapSM) Snapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return json.Marshal(s.m)
}

func (s *mapSM) Restore(b []byte) error {
	m := map[string]string{}
	if len(b) > 0 {
		if err := json.Unmarshal(b, &m); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.m = m
	return nil
}

func kvCmd(k, v string) []byte {
	b, _ := json.Marshal([2]string{k, v})
	return b
}

// localNet connects Nodes in-process through buffered channels, one pump
// goroutine per node.
type localNet struct {
	mu       sync.Mutex
	nodes    map[NodeID]*Node
	inbox    map[NodeID]chan Message
	isolated map[NodeID]bool
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
}

func newLocalNet() *localNet {
	ctx, cancel := context.WithCancel(context.Background())
	return &localNet{nodes: map[NodeID]*Node{}, inbox: map[NodeID]chan Message{}, isolated: map[NodeID]bool{}, ctx: ctx, cancel: cancel}
}

type localTransport struct {
	net *localNet
	id  NodeID
}

func (t *localTransport) Send(msgs []Message) {
	t.net.mu.Lock()
	defer t.net.mu.Unlock()
	for _, m := range msgs {
		if t.net.isolated[m.From] || t.net.isolated[m.To] {
			continue
		}
		if ch := t.net.inbox[m.To]; ch != nil {
			select {
			case ch <- m:
			default: // drop when full, like a real transport
			}
		}
	}
}

func (t *localTransport) SetMembership(Membership) {}

func (n *localNet) attach(id NodeID, node *Node) {
	ch := make(chan Message, 4096)
	n.mu.Lock()
	n.nodes[id], n.inbox[id] = node, ch
	n.mu.Unlock()
	n.wg.Add(1)
	go func() {
		defer n.wg.Done()
		for {
			select {
			case <-n.ctx.Done():
				return
			case <-node.Done():
				return
			case m := <-ch:
				_ = node.Step(n.ctx, m)
			}
		}
	}()
}

func (n *localNet) detach(id NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.inbox, id)
	delete(n.nodes, id)
}

func (n *localNet) close() {
	n.cancel()
	n.wg.Wait()
}

type testCluster struct {
	t       testing.TB
	net     *localNet
	nodes   map[NodeID]*Node
	sms     map[NodeID]*mapSM
	stores  map[NodeID]Storage
	members Membership
	thresh  uint64
}

func newTestCluster(t testing.TB, n int, stores func(id NodeID) Storage, threshold uint64) *testCluster {
	t.Helper()
	tc := &testCluster{t: t, net: newLocalNet(), nodes: map[NodeID]*Node{}, sms: map[NodeID]*mapSM{}, stores: map[NodeID]Storage{}, thresh: threshold}
	for i := 1; i <= n; i++ {
		tc.members = append(tc.members, Member{ID: NodeID(i), Addr: fmt.Sprintf("n%d", i)})
	}
	for i := 1; i <= n; i++ {
		id := NodeID(i)
		tc.stores[id] = stores(id)
		if err := Bootstrap(tc.stores[id], tc.members); err != nil {
			t.Fatal(err)
		}
		tc.start(id)
	}
	t.Cleanup(tc.stop)
	return tc
}

func (tc *testCluster) start(id NodeID) {
	sm := newMapSM()
	node, err := StartNode(NodeConfig{
		Config: Config{ID: id, Storage: tc.stores[id], ElectionTick: 10, HeartbeatTick: 1,
			PreVote: true, CheckQuorum: true},
		TickInterval:      10 * time.Millisecond,
		SnapshotThreshold: tc.thresh,
		StateMachine:      sm,
		Transport:         &localTransport{net: tc.net, id: id},
	})
	if err != nil {
		tc.t.Fatal(err)
	}
	tc.nodes[id], tc.sms[id] = node, sm
	tc.net.attach(id, node)
}

func (tc *testCluster) stopNode(id NodeID) {
	if n := tc.nodes[id]; n != nil {
		n.Stop()
		tc.net.detach(id)
		delete(tc.nodes, id)
	}
}

func (tc *testCluster) stop() {
	for id := range tc.nodes {
		tc.stopNode(id)
	}
	tc.net.close()
}

func (tc *testCluster) waitLeader() *Node {
	tc.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range tc.nodes {
			if n.SoftState().Role == Leader {
				return n
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	tc.t.Fatal("no leader elected")
	return nil
}

// propose retries on whichever node is leader (leadership can move under
// heavy CPU load) and returns the state machine's result.
func (tc *testCluster) propose(data []byte) any {
	tc.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var err error
	for ctx.Err() == nil {
		leader := tc.waitLeader()
		pctx, pcancel := context.WithTimeout(ctx, time.Second)
		var res any
		res, err = leader.Propose(pctx, data)
		pcancel()
		if err == nil {
			return res
		}
	}
	tc.t.Fatalf("proposal did not commit: %v", err)
	return nil
}

// onLeader runs fn on the current leader until it succeeds.
func (tc *testCluster) onLeader(fn func(context.Context, *Node) error) {
	tc.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var err error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err = fn(ctx, tc.waitLeader())
		cancel()
		if err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	tc.t.Fatalf("operation on leader failed: %v", err)
}

// read performs a ReadIndex on the current leader, retrying across leader
// changes, and returns the node that served it.
func (tc *testCluster) read() *Node {
	tc.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var err error
	for ctx.Err() == nil {
		leader := tc.waitLeader()
		rctx, rcancel := context.WithTimeout(ctx, time.Second)
		err = leader.ReadIndex(rctx)
		rcancel()
		if err == nil {
			return leader
		}
	}
	tc.t.Fatalf("ReadIndex did not succeed: %v", err)
	return nil
}

func TestNodeProposeAndRead(t *testing.T) {
	tc := newTestCluster(t, 3, func(NodeID) Storage { return NewMemoryStorage() }, 0)
	ctx := context.Background()
	for i := 0; i < 50; i++ {
		res := tc.propose(kvCmd("k", fmt.Sprint(i)))
		if res != fmt.Sprint(i) {
			t.Fatalf("result = %v", res)
		}
	}
	leader := tc.read()
	if v, _ := tc.sms[leader.ID()].get("k"); v != "49" {
		t.Fatalf("leader read %q", v)
	}
	for id, n := range tc.nodes {
		if id == leader.ID() {
			continue
		}
		_, err := n.Propose(ctx, kvCmd("x", "y"))
		if err == nil && n.SoftState().Role == Leader {
			continue // leadership moved here meanwhile
		}
		var nl *NotLeaderError
		if !errors.As(err, &nl) || nl.Leader == id {
			t.Fatalf("follower propose: %v", err)
		}
		if err := n.ReadIndex(ctx); !errors.Is(err, ErrNotLeader) && n.SoftState().Role != Leader {
			t.Fatalf("follower read: %v", err)
		}
	}
	st, err := leader.Status(ctx)
	if err != nil || st.Applied < 50 || len(st.Members) != 3 {
		t.Fatalf("status = %+v, %v", st, err)
	}
	if st.Role == Leader && len(st.Progress) != 3 {
		t.Fatalf("leader status lacks progress: %+v", st)
	}
}

func TestNodeFailover(t *testing.T) {
	tc := newTestCluster(t, 3, func(NodeID) Storage { return NewMemoryStorage() }, 0)
	tc.propose(kvCmd("a", "1"))
	old := tc.waitLeader()
	tc.stopNode(old.ID())
	tc.propose(kvCmd("a", "2"))
	if tc.waitLeader().ID() == old.ID() {
		t.Fatal("stopped node still leader")
	}
	// Restart the old leader from its storage; it catches up.
	tc.start(old.ID())
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if v, _ := tc.sms[old.ID()].get("a"); v == "2" {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("restarted node did not catch up")
}

func TestNodeFileStorageRestartWithSnapshots(t *testing.T) {
	dirs := map[NodeID]string{}
	open := func(id NodeID) Storage {
		if dirs[id] == "" {
			dirs[id] = t.TempDir()
		}
		s, err := OpenFileStorage(dirs[id])
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	tc := newTestCluster(t, 3, open, 20)
	for i := 0; i < 60; i++ {
		tc.propose(kvCmd(fmt.Sprint("k", i%7), fmt.Sprint(i)))
	}
	tc.stop()
	for _, s := range tc.stores {
		s.Close()
	}

	// Full-cluster restart from disk.
	tc2 := newTestCluster(t, 3, open, 20)
	defer func() {
		tc2.stop()
		for _, s := range tc2.stores {
			s.Close()
		}
	}()
	tc2.propose(kvCmd("final", "x"))
	leader := tc2.read()
	if v, _ := tc2.sms[leader.ID()].get("k3"); v != "59" {
		t.Fatalf("after restart k3 = %q, want 59", v)
	}
	if leader.Metrics().SnapshotsTaken.Load() == 0 {
		st, _ := leader.Status(context.Background())
		if st.SnapshotIndex == 0 {
			t.Fatal("expected a snapshot to exist after 60 entries with threshold 20")
		}
	}
}

func TestNodeStopFailsPendingRequests(t *testing.T) {
	tc := newTestCluster(t, 3, func(NodeID) Storage { return NewMemoryStorage() }, 0)
	leader := tc.waitLeader()
	tc.net.mu.Lock()
	tc.net.isolated[leader.ID()] = true
	tc.net.mu.Unlock()
	errc := make(chan error, 2)
	go func() {
		_, err := leader.Propose(context.Background(), kvCmd("z", "z"))
		errc <- err
	}()
	go func() { errc <- leader.ReadIndex(context.Background()) }()
	time.Sleep(20 * time.Millisecond)
	tc.stopNode(leader.ID())
	for i := 0; i < 2; i++ {
		select {
		case err := <-errc:
			if !errors.Is(err, ErrStopped) && !errors.Is(err, ErrLeadershipLost) && !errors.Is(err, ErrNotLeader) {
				t.Fatalf("pending request returned %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("pending request not released by Stop")
		}
	}
	if _, err := leader.Propose(context.Background(), nil); !errors.Is(err, ErrStopped) {
		t.Fatalf("propose after stop: %v", err)
	}
}

func TestNodeMembershipChange(t *testing.T) {
	tc := newTestCluster(t, 3, func(NodeID) Storage { return NewMemoryStorage() }, 0)
	tc.propose(kvCmd("a", "1"))
	// Start an empty fourth server and add it.
	tc.stores[4] = NewMemoryStorage()
	tc.start(4)
	tc.onLeader(func(ctx context.Context, n *Node) error {
		err := n.AddMember(ctx, 4, "n4")
		if errors.Is(err, ErrInvalidConfChange) && n.Members().Contains(4) {
			return nil // an earlier attempt that timed out did commit
		}
		return err
	})
	tc.propose(kvCmd("b", "2"))
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if v, _ := tc.sms[4].get("b"); v == "2" && len(tc.nodes[4].Members()) == 4 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if v, _ := tc.sms[4].get("a"); v != "1" {
		t.Fatalf("new member did not replicate history: a=%q", v)
	}
	tc.onLeader(func(ctx context.Context, n *Node) error {
		err := n.RemoveMember(ctx, 4)
		if errors.Is(err, ErrInvalidConfChange) && !n.Members().Contains(4) {
			return nil
		}
		return err
	})
	if got := len(tc.waitLeader().Members()); got != 3 {
		t.Fatalf("members after removal: %d", got)
	}
}
