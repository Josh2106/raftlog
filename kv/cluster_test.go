package kv_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/Josh2106/raftlog/kv"
	"github.com/Josh2106/raftlog/raft"
	"github.com/Josh2106/raftlog/transport"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

// server is one in-process raftkv server: Raft node, HTTP transport and KV
// API on a real loopback socket.
type server struct {
	id      raft.NodeID
	addr    string
	ln      net.Listener
	storage raft.Storage
	node    *raft.Node
	tr      *transport.HTTP
	http    *http.Server
	done    chan struct{}
}

func (s *server) stop() {
	if s.http == nil {
		return
	}
	_ = s.http.Close()
	<-s.done
	s.node.Stop()
	s.tr.Close()
	s.http = nil
}

func startServer(t *testing.T, id raft.NodeID, ln net.Listener, storage raft.Storage) *server {
	t.Helper()
	s := &server{id: id, addr: ln.Addr().String(), ln: ln, storage: storage, done: make(chan struct{})}
	s.tr = transport.NewHTTP(id, s.addr, nil)
	store := kv.NewStore()
	node, err := raft.StartNode(raft.NodeConfig{
		Config:            raft.Config{ID: id, Storage: storage, PreVote: true, CheckQuorum: true},
		TickInterval:      10 * time.Millisecond,
		SnapshotThreshold: 50,
		StateMachine:      store,
		Transport:         s.tr,
	})
	if err != nil {
		t.Fatal(err)
	}
	s.node = node
	mux := http.NewServeMux()
	mux.Handle(transport.MessagesPath, s.tr.Handler(node))
	kv.NewServer(node, store, nil, nil).Register(mux)
	s.http = &http.Server{Handler: mux}
	go func() {
		defer close(s.done)
		_ = s.http.Serve(ln)
	}()
	return s
}

func startCluster(t *testing.T, n int) []*server {
	t.Helper()
	var lns []net.Listener
	var members raft.Membership
	for i := 1; i <= n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns = append(lns, ln)
		members = append(members, raft.Member{ID: raft.NodeID(i), Addr: ln.Addr().String()})
	}
	var servers []*server
	for i, ln := range lns {
		st, err := raft.OpenFileStorage(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		if err := raft.Bootstrap(st, members); err != nil {
			t.Fatal(err)
		}
		servers = append(servers, startServer(t, raft.NodeID(i+1), ln, st))
	}
	t.Cleanup(func() {
		for _, s := range servers {
			s.stop()
			s.storage.Close()
		}
	})
	return servers
}

func addrs(servers []*server) []string {
	out := make([]string, len(servers))
	for i, s := range servers {
		out[i] = s.addr
	}
	return out
}

func waitLeader(t *testing.T, servers []*server) *server {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, s := range servers {
			if s.http != nil && s.node.SoftState().Role == raft.Leader {
				return s
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no leader")
	return nil
}

func TestClusterPutGetDelete(t *testing.T) {
	servers := startCluster(t, 3)
	c := kv.NewClient(addrs(servers))
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := 0; i < 20; i++ {
		if err := c.Put(ctx, fmt.Sprint("key", i), fmt.Sprint("v", i)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 20; i++ {
		v, err := c.Get(ctx, fmt.Sprint("key", i))
		if err != nil || v != fmt.Sprint("v", i) {
			t.Fatalf("get key%d = %q, %v", i, v, err)
		}
	}
	if err := c.Delete(ctx, "key3"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(ctx, "key3"); !errors.Is(err, kv.ErrNotFound) {
		t.Fatalf("get deleted key: %v", err)
	}
}

func TestFollowerRedirectsToLeader(t *testing.T) {
	servers := startCluster(t, 3)
	leader := waitLeader(t, servers)
	var follower *server
	for _, s := range servers {
		if s != leader {
			follower = s
			break
		}
	}
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer noFollow.CloseIdleConnections()
	req, _ := http.NewRequest(http.MethodPut, "http://"+follower.addr+"/kv/a", strings.NewReader("1"))
	resp, err := noFollow.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect || !strings.Contains(resp.Header.Get("Location"), leader.addr) {
		t.Fatalf("follower answered %s, Location %q (leader %s)", resp.Status, resp.Header.Get("Location"), leader.addr)
	}
	// Stale reads are served locally by any server.
	resp, err = noFollow.Get("http://" + follower.addr + "/kv/missing?stale=true")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("stale read status %s", resp.Status)
	}
}

func TestDuplicateRequestIsAppliedOnce(t *testing.T) {
	servers := startCluster(t, 3)
	leader := waitLeader(t, servers)
	put := func(value string, seq int) {
		req, _ := http.NewRequest(http.MethodPut, "http://"+leader.addr+"/kv/k", strings.NewReader(value))
		req.Header.Set(kv.HeaderClientID, "99")
		req.Header.Set(kv.HeaderSeq, strconv.Itoa(seq))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("put status %s", resp.Status)
		}
	}
	put("v1", 1)
	put("v2", 2)
	put("v1", 1) // a delayed retry of the first request
	defer http.DefaultClient.CloseIdleConnections()
	c := kv.NewClient([]string{leader.addr})
	defer c.Close()
	v, err := c.Get(context.Background(), "k")
	if err != nil || v != "v2" {
		t.Fatalf("k = %q, %v; want v2", v, err)
	}
}

func TestLeaderCrashDataSurvives(t *testing.T) {
	servers := startCluster(t, 3)
	c := kv.NewClient(addrs(servers))
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Put(ctx, "durable", "yes"); err != nil {
		t.Fatal(err)
	}
	old := waitLeader(t, servers)
	oldTerm := old.node.SoftState().Term
	old.stop()

	// The client fails over to the new leader.
	if err := c.Put(ctx, "after", "failover"); err != nil {
		t.Fatal(err)
	}
	nl := waitLeader(t, servers)
	if nl == old || nl.node.SoftState().Term <= oldTerm {
		t.Fatalf("no new leader: %d term %d", nl.id, nl.node.SoftState().Term)
	}
	if v, err := c.Get(ctx, "durable"); err != nil || v != "yes" {
		t.Fatalf("durable = %q, %v", v, err)
	}

	// Restart the old leader from disk on the same address.
	ln, err := net.Listen("tcp", old.addr)
	if err != nil {
		t.Skipf("cannot rebind %s: %v", old.addr, err)
	}
	for i, s := range servers {
		if s == old {
			servers[i] = startServer(t, old.id, ln, old.storage)
		}
	}
	restarted := servers[old.id-1]
	// It must catch up (from its own log plus replication) and serve the
	// write made while it was down.
	defer http.DefaultClient.CloseIdleConnections()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://" + restarted.addr + "/kv/after?stale=true")
		if err == nil {
			ok := resp.StatusCode == http.StatusOK
			resp.Body.Close()
			if ok {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("restarted node did not catch up")
}

func TestMembershipOverHTTP(t *testing.T) {
	servers := startCluster(t, 3)
	c := kv.NewClient(addrs(servers))
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Put(ctx, "before", "join"); err != nil {
		t.Fatal(err)
	}
	// A fourth server starts empty (no bootstrap) and is added.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	st, err := raft.OpenFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s4 := startServer(t, 4, ln, st)
	defer func() {
		s4.stop()
		st.Close()
	}()
	if err := c.AddMember(ctx, 4, s4.addr); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && len(s4.node.Members()) != 4 {
		time.Sleep(10 * time.Millisecond)
	}
	if len(s4.node.Members()) != 4 {
		t.Fatalf("new server sees members %v", s4.node.Members())
	}
	if err := c.RemoveMember(ctx, 4); err != nil {
		t.Fatal(err)
	}
	leader := waitLeader(t, servers)
	if leader.node.Members().Contains(4) {
		t.Fatal("node 4 still a member")
	}
}
