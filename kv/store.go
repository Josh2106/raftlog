// Package kv implements a replicated key-value store on top of package raft:
// a deterministic state machine (Store), an HTTP/JSON API (Server), and a
// client with leader discovery and retries (Client).
package kv

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sync"

	"github.com/Josh2106/raftlog/raft"
)

// Op is a mutating operation. Reads do not go through the log; they are
// served locally after a ReadIndex round.
type Op string

// Supported mutating operations.
const (
	OpPut    Op = "put"
	OpDelete Op = "delete"
)

// Command is the payload of a raft.EntryNormal entry.
//
// ClientID and Seq give exactly-once semantics for retried requests (as in
// the MIT 6.5840 KV lab and dissertation §6.3): each client numbers its
// requests, issues one at a time, and the store ignores any command whose
// Seq is not greater than the last one applied for that client. Zero
// ClientID disables deduplication.
type Command struct {
	Op       Op     `json:"op"`
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	ClientID uint64 `json:"client_id,omitempty"`
	Seq      uint64 `json:"seq,omitempty"`
}

// Encode serializes the command.
func (c Command) Encode() ([]byte, error) {
	b, err := json.Marshal(c)
	if err != nil {
		return nil, fmt.Errorf("kv: encode command: %w", err)
	}
	return b, nil
}

// DecodeCommand parses a command produced by Encode.
func DecodeCommand(b []byte) (Command, error) {
	var c Command
	if err := json.Unmarshal(b, &c); err != nil {
		return Command{}, fmt.Errorf("kv: decode command: %w", err)
	}
	return c, nil
}

// ApplyResult is returned by Store.Apply (and therefore by raft.Node.Propose).
type ApplyResult struct {
	// Duplicate is true if the command was a retry of one already applied.
	Duplicate bool
	// Err is set if the command was malformed. Malformed commands are
	// still "applied" (as no-ops) so every replica stays identical.
	Err error
}

// ErrBadCommand is reported for undecodable or unknown commands.
var ErrBadCommand = errors.New("kv: bad command")

// Store is the key-value state machine. It implements raft.StateMachine.
// Apply, Snapshot and Restore are called by the Raft goroutine; Get may be
// called concurrently from request handlers.
type Store struct {
	mu       sync.RWMutex
	data     map[string]string
	sessions map[uint64]uint64 // client ID -> highest applied Seq
}

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{data: make(map[string]string), sessions: make(map[uint64]uint64)}
}

// Apply implements raft.StateMachine.
func (s *Store) Apply(e raft.Entry) any {
	cmd, err := DecodeCommand(e.Data)
	if err != nil {
		return ApplyResult{Err: fmt.Errorf("%w: %w", ErrBadCommand, err)}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if cmd.ClientID != 0 {
		if cmd.Seq <= s.sessions[cmd.ClientID] {
			return ApplyResult{Duplicate: true}
		}
		s.sessions[cmd.ClientID] = cmd.Seq
	}
	switch cmd.Op {
	case OpPut:
		s.data[cmd.Key] = cmd.Value
	case OpDelete:
		delete(s.data, cmd.Key)
	default:
		return ApplyResult{Err: fmt.Errorf("%w: unknown op %q", ErrBadCommand, cmd.Op)}
	}
	return ApplyResult{}
}

// Get returns the value for key from local state. For a linearizable read,
// call raft.Node.ReadIndex first.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}

type snapshotData struct {
	Data     map[string]string `json:"data"`
	Sessions map[uint64]uint64 `json:"sessions"`
}

// Snapshot implements raft.StateMachine. The deduplication table is part of
// the snapshot; otherwise a retried command could be applied twice on a
// replica restored from a snapshot.
func (s *Store) Snapshot() ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := json.Marshal(snapshotData{Data: s.data, Sessions: s.sessions})
	if err != nil {
		return nil, fmt.Errorf("kv: snapshot: %w", err)
	}
	return b, nil
}

// Restore implements raft.StateMachine.
func (s *Store) Restore(b []byte) error {
	sd := snapshotData{}
	if len(b) > 0 {
		if err := json.Unmarshal(b, &sd); err != nil {
			return fmt.Errorf("kv: restore: %w", err)
		}
	}
	if sd.Data == nil {
		sd.Data = make(map[string]string)
	}
	if sd.Sessions == nil {
		sd.Sessions = make(map[uint64]uint64)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data, s.sessions = sd.Data, sd.Sessions
	return nil
}

// Dump returns a copy of all key-value pairs (for tests).
func (s *Store) Dump() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return maps.Clone(s.data)
}
