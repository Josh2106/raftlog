package transport

import (
	"context"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"go.uber.org/goleak"

	"github.com/Josh2106/raftlog/raft"
)

func TestMain(m *testing.M) { goleak.VerifyTestMain(m) }

type recorder struct {
	mu   sync.Mutex
	msgs []raft.Message
}

func (r *recorder) Step(_ context.Context, m raft.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.msgs = append(r.msgs, m)
	return nil
}

func (r *recorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.msgs)
}

func TestHTTPRoundTrip(t *testing.T) {
	// Receiver: node 2.
	recv := &recorder{}
	rt := NewHTTP(2, "", nil)
	defer rt.Close()
	srv := httptest.NewServer(rt.Handler(recv))
	defer srv.Close()

	// Sender: node 1, which knows node 2's address.
	st := NewHTTP(1, "127.0.0.1:1111", nil)
	defer st.Close()
	st.SetMembership(raft.NewMembership(
		raft.Member{ID: 1, Addr: "127.0.0.1:1111"},
		raft.Member{ID: 2, Addr: strings.TrimPrefix(srv.URL, "http://")},
	))
	snap := &raft.Snapshot{Meta: raft.SnapshotMeta{Index: 5, Term: 2}, Data: []byte("state")}
	var msgs []raft.Message
	for i := 0; i < 100; i++ {
		msgs = append(msgs, raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 3,
			Entries: []raft.Entry{{Index: uint64(i + 1), Term: 3, Data: []byte("x")}}})
	}
	msgs = append(msgs, raft.Message{Type: raft.MsgSnap, From: 1, To: 2, Term: 3, Snapshot: snap})
	msgs = append(msgs, raft.Message{Type: raft.MsgApp, From: 1, To: 9, Term: 3}) // unknown peer: dropped
	st.Send(msgs)

	deadline := time.Now().Add(5 * time.Second)
	for recv.count() < 101 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := recv.count(); n != 101 {
		t.Fatalf("received %d messages, want 101", n)
	}
	recv.mu.Lock()
	last := recv.msgs[100]
	first := recv.msgs[0]
	recv.mu.Unlock()
	if last.Snapshot == nil || string(last.Snapshot.Data) != "state" || first.Entries[0].Index != 1 {
		t.Fatalf("messages corrupted in transit: %+v / %+v", first, last)
	}
	if st.Dropped.Load() != 1 {
		t.Fatalf("dropped = %d, want 1", st.Dropped.Load())
	}
	// The receiver learned node 1's address from the batch.
	rt.mu.Lock()
	_, learned := rt.peers[1]
	rt.mu.Unlock()
	if !learned {
		t.Fatal("receiver did not learn sender address")
	}
}

func TestSendToDeadPeerDoesNotBlock(t *testing.T) {
	tr := NewHTTP(1, "127.0.0.1:1", nil)
	defer tr.Close()
	tr.AddPeer(2, "127.0.0.1:1") // nothing listens on port 1
	done := make(chan struct{})
	go func() {
		for i := 0; i < 10000; i++ {
			tr.Send([]raft.Message{{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1}})
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Send blocked on an unreachable peer")
	}
}
