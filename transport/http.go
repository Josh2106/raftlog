// Package transport provides an HTTP/JSON implementation of raft.Transport.
//
// Each peer gets a bounded send queue drained by one goroutine that batches
// queued messages into a single POST /raft/messages request. When a queue is
// full, messages are dropped: Raft retransmits on its own (heartbeats,
// probes), so dropping is preferable to blocking the consensus goroutine on
// a slow or dead peer.
//
// HTTP/JSON was chosen over gRPC to keep the module dependency-free (no
// protoc toolchain) and to make the wire format inspectable with curl.
package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Josh2106/raftlog/raft"
)

// MessagesPath is the HTTP path peers POST message batches to.
const MessagesPath = "/raft/messages"

const (
	queueSize    = 4096
	maxBatchSize = 128
)

// Batch is the wire format of one POST.
type Batch struct {
	From     raft.NodeID    `json:"from"`
	FromAddr string         `json:"from_addr"`
	Messages []raft.Message `json:"messages"`
}

// Stepper receives messages; *raft.Node implements it.
type Stepper interface {
	Step(ctx context.Context, m raft.Message) error
}

// HTTP is a raft.Transport that sends messages over HTTP.
type HTTP struct {
	id     raft.NodeID
	addr   string
	client *http.Client
	logger *slog.Logger

	mu     sync.Mutex
	peers  map[raft.NodeID]*peer
	closed bool
	wg     sync.WaitGroup

	// Dropped counts messages discarded because a queue was full or the
	// peer was unknown.
	Dropped atomic.Uint64
	// SendErrors counts failed POSTs.
	SendErrors atomic.Uint64
}

type peer struct {
	id     raft.NodeID
	url    string
	queue  chan raft.Message
	ctx    context.Context
	cancel context.CancelFunc
}

// NewHTTP returns a transport for server id, which advertises addr
// (host:port) to peers.
func NewHTTP(id raft.NodeID, addr string, logger *slog.Logger) *HTTP {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &HTTP{
		id:     id,
		addr:   addr,
		client: &http.Client{Timeout: 3 * time.Second},
		logger: logger.With("component", "transport"),
		peers:  make(map[raft.NodeID]*peer),
	}
}

// Send implements raft.Transport. It never blocks.
func (t *HTTP) Send(msgs []raft.Message) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, m := range msgs {
		p := t.peers[m.To]
		if p == nil {
			t.Dropped.Add(1)
			continue
		}
		select {
		case p.queue <- m:
		default:
			t.Dropped.Add(1)
		}
	}
}

// SetMembership implements raft.Transport. Peers that leave the
// configuration are kept: a removed server may still need to hear that it
// was removed, and responses to it are harmless.
func (t *HTTP) SetMembership(m raft.Membership) {
	for _, mem := range m {
		t.AddPeer(mem.ID, mem.Addr)
	}
}

// AddPeer registers (or updates the address of) a peer.
func (t *HTTP) AddPeer(id raft.NodeID, addr string) {
	if id == t.id || addr == "" {
		return
	}
	url := addr
	if !strings.HasPrefix(url, "http://") && !strings.HasPrefix(url, "https://") {
		url = "http://" + url
	}
	url += MessagesPath
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	if p, ok := t.peers[id]; ok {
		if p.url == url {
			return
		}
		p.cancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &peer{id: id, url: url, queue: make(chan raft.Message, queueSize), ctx: ctx, cancel: cancel}
	t.peers[id] = p
	t.wg.Add(1)
	go t.runPeer(p)
}

// Close stops all sender goroutines and waits for them.
func (t *HTTP) Close() {
	t.mu.Lock()
	if !t.closed {
		t.closed = true
		for id, p := range t.peers {
			p.cancel()
			delete(t.peers, id)
		}
	}
	t.mu.Unlock()
	t.wg.Wait()
	t.client.CloseIdleConnections()
}

func (t *HTTP) runPeer(p *peer) {
	defer t.wg.Done()
	batch := make([]raft.Message, 0, maxBatchSize)
	for {
		select {
		case <-p.ctx.Done():
			return
		case m := <-p.queue:
			batch = append(batch[:0], m)
		}
	fill:
		for len(batch) < maxBatchSize {
			select {
			case m := <-p.queue:
				batch = append(batch, m)
			default:
				break fill
			}
		}
		if err := t.post(p.ctx, p, batch); err != nil {
			t.SendErrors.Add(1)
			t.logger.Debug("send failed", "peer", p.id, "messages", len(batch), "err", err)
		}
	}
}

func (t *HTTP) post(ctx context.Context, p *peer, msgs []raft.Message) error {
	body, err := json.Marshal(Batch{From: t.id, FromAddr: t.addr, Messages: msgs})
	if err != nil {
		return fmt.Errorf("encode batch: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := t.client.Do(req)
	if err != nil {
		return fmt.Errorf("post: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("post: unexpected status %s", resp.Status)
	}
	return nil
}

// Handler returns an http.Handler for MessagesPath that feeds received
// messages to s. It also learns the sender's address, which lets a newly
// added server answer the leader before it has replicated the
// configuration entry that names its peers.
func (t *HTTP) Handler(s Stepper) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var b Batch
		if err := json.NewDecoder(io.LimitReader(r.Body, 512<<20)).Decode(&b); err != nil {
			http.Error(w, "bad batch: "+err.Error(), http.StatusBadRequest)
			return
		}
		t.mu.Lock()
		_, known := t.peers[b.From]
		t.mu.Unlock()
		if !known {
			t.AddPeer(b.From, b.FromAddr)
		}
		for _, m := range b.Messages {
			if err := s.Step(r.Context(), m); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})
}
