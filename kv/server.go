package kv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/Josh2106/raftlog/raft"
)

// Header names used by Client for request deduplication.
const (
	HeaderClientID = "X-Client-Id"
	HeaderSeq      = "X-Request-Seq"
)

// Server exposes a Store replicated by a raft.Node over HTTP/JSON:
//
//	GET    /kv/{key}             linearizable read via ReadIndex (leader only)
//	GET    /kv/{key}?stale=true  local read on any server (may be stale)
//	PUT    /kv/{key}             body is the value
//	DELETE /kv/{key}
//	GET    /status               Raft status and counters as JSON
//	GET    /metrics              counters in Prometheus text format
//	POST   /cluster/members      {"id":4,"addr":"127.0.0.1:7004"}
//	DELETE /cluster/members/{id}
//
// Non-leaders answer requests that need the leader with 307 Temporary
// Redirect to the leader (curl -L and Go's http.Client follow it), or 503 if
// no leader is known.
type Server struct {
	node    *raft.Node
	store   *Store
	timeout time.Duration
	logger  *slog.Logger
	extra   func() map[string]uint64
}

// NewServer returns a Server. extraMetrics, if non-nil, contributes
// additional counters (e.g. transport drops) to /metrics.
func NewServer(node *raft.Node, store *Store, logger *slog.Logger, extraMetrics func() map[string]uint64) *Server {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &Server{node: node, store: store, timeout: 5 * time.Second, logger: logger, extra: extraMetrics}
}

// Register adds the server's routes to mux.
func (s *Server) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /kv/{key}", s.handleGet)
	mux.HandleFunc("PUT /kv/{key}", s.handlePut)
	mux.HandleFunc("DELETE /kv/{key}", s.handleDelete)
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("POST /cluster/members", s.handleAddMember)
	mux.HandleFunc("DELETE /cluster/members/{id}", s.handleRemoveMember)
}

type errorBody struct {
	Error  string      `json:"error"`
	Leader raft.NodeID `json:"leader,omitempty"`
}

type getBody struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// fail maps an error to an HTTP response, redirecting to the leader when
// appropriate.
func (s *Server) fail(w http.ResponseWriter, r *http.Request, err error) {
	var nl *raft.NotLeaderError
	switch {
	case errors.As(err, &nl) && nl.LeaderAddr != "":
		target := "http://" + strings.TrimPrefix(nl.LeaderAddr, "http://") + r.URL.RequestURI()
		w.Header().Set("Location", target)
		writeJSON(w, http.StatusTemporaryRedirect, errorBody{Error: err.Error(), Leader: nl.Leader})
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost),
		errors.Is(err, raft.ErrProposalDropped), errors.Is(err, raft.ErrNotReady),
		errors.Is(err, raft.ErrResultUnknown):
		writeJSON(w, http.StatusServiceUnavailable, errorBody{Error: err.Error()})
	case errors.Is(err, raft.ErrConfChangeInProgress), errors.Is(err, raft.ErrInvalidConfChange):
		writeJSON(w, http.StatusConflict, errorBody{Error: err.Error()})
	case errors.Is(err, context.DeadlineExceeded):
		writeJSON(w, http.StatusGatewayTimeout, errorBody{Error: "timed out waiting for commit"})
	default:
		s.logger.Warn("request failed", "path", r.URL.Path, "err", err)
		writeJSON(w, http.StatusInternalServerError, errorBody{Error: err.Error()})
	}
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if r.URL.Query().Get("stale") != "true" {
		ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
		defer cancel()
		if err := s.node.ReadIndex(ctx); err != nil {
			s.fail(w, r, err)
			return
		}
	}
	v, ok := s.store.Get(key)
	if !ok {
		writeJSON(w, http.StatusNotFound, errorBody{Error: "key not found"})
		return
	}
	writeJSON(w, http.StatusOK, getBody{Key: key, Value: v})
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	value, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: err.Error()})
		return
	}
	s.propose(w, r, Command{Op: OpPut, Key: r.PathValue("key"), Value: string(value)})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	s.propose(w, r, Command{Op: OpDelete, Key: r.PathValue("key")})
}

func (s *Server) propose(w http.ResponseWriter, r *http.Request, cmd Command) {
	var err error
	if v := r.Header.Get(HeaderClientID); v != "" {
		if cmd.ClientID, err = strconv.ParseUint(v, 10, 64); err != nil {
			writeJSON(w, http.StatusBadRequest, errorBody{Error: "bad " + HeaderClientID})
			return
		}
		if cmd.Seq, err = strconv.ParseUint(r.Header.Get(HeaderSeq), 10, 64); err != nil || cmd.Seq == 0 {
			writeJSON(w, http.StatusBadRequest, errorBody{Error: "bad or missing " + HeaderSeq})
			return
		}
	}
	data, err := cmd.Encode()
	if err != nil {
		s.fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()
	res, err := s.node.Propose(ctx, data)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if ar, ok := res.(ApplyResult); ok && ar.Err != nil {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: ar.Err.Error()})
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type memberBody struct {
	ID   raft.NodeID `json:"id"`
	Addr string      `json:"addr"`
}

func (s *Server) handleAddMember(w http.ResponseWriter, r *http.Request) {
	var b memberBody
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&b); err != nil || b.ID == raft.None || b.Addr == "" {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: `body must be {"id": <non-zero>, "addr": "host:port"}`})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()
	if err := s.node.AddMember(ctx, b.ID, b.Addr); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleRemoveMember(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
	if err != nil || id == 0 {
		writeJSON(w, http.StatusBadRequest, errorBody{Error: "bad member id"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.timeout)
	defer cancel()
	if err := s.node.RemoveMember(ctx, raft.NodeID(id)); err != nil {
		s.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// StatusBody is the JSON returned by GET /status.
type StatusBody struct {
	raft.Status
	Keys    int               `json:"keys"`
	Metrics map[string]uint64 `json:"metrics"`
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	st, err := s.node.Status(ctx)
	if err != nil {
		s.fail(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, StatusBody{Status: st, Keys: s.store.Len(), Metrics: s.counters()})
}

func (s *Server) counters() map[string]uint64 {
	m := s.node.Metrics()
	out := map[string]uint64{
		"proposals_total":     m.ProposalsTotal.Load(),
		"proposals_failed":    m.ProposalsFailed.Load(),
		"entries_applied":     m.EntriesApplied.Load(),
		"read_index_total":    m.ReadIndexTotal.Load(),
		"read_index_failed":   m.ReadIndexFailed.Load(),
		"messages_sent":       m.MessagesSent.Load(),
		"messages_received":   m.MessagesReceived.Load(),
		"leader_changes":      m.LeaderChanges.Load(),
		"term_changes":        m.TermChanges.Load(),
		"snapshots_taken":     m.SnapshotsTaken.Load(),
		"snapshots_installed": m.SnapshotsInstalled.Load(),
	}
	if s.extra != nil {
		for k, v := range s.extra() {
			out[k] = v
		}
	}
	return out
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	ss := s.node.SoftState()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# TYPE raft_term gauge\nraft_term %d\n", ss.Term)
	isLeader := 0
	if ss.Role == raft.Leader {
		isLeader = 1
	}
	fmt.Fprintf(w, "# TYPE raft_is_leader gauge\nraft_is_leader %d\n", isLeader)
	fmt.Fprintf(w, "# TYPE kv_keys gauge\nkv_keys %d\n", s.store.Len())
	c := s.counters()
	for _, k := range slices.Sorted(maps.Keys(c)) {
		fmt.Fprintf(w, "# TYPE raft_%s counter\nraft_%s %d\n", k, k, c[k])
	}
}
