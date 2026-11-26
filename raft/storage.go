package raft

import (
	"encoding/json"
	"fmt"
	"slices"
	"sync"
)

// PersistentState is everything a server needs to recover after a crash.
type PersistentState struct {
	HardState HardState
	// Snapshot is the most recent snapshot, or nil if none was taken.
	Snapshot *Snapshot
	// Entries are the log entries following the snapshot (or starting at
	// index 1 if there is no snapshot), in order.
	Entries []Entry
}

// Storage durably stores Raft's persistent state. Implementations must make
// each call durable before returning: RawNode relies on this to never send a
// message (vote, AppendEntries acknowledgement) that depends on state that
// could be lost in a crash.
//
// Storage methods are called from a single goroutine.
type Storage interface {
	// InitialState returns the state persisted so far. It is called once
	// when a RawNode is created.
	InitialState() (PersistentState, error)
	// Save durably records hs (if non-nil) and entries. If entries is
	// non-empty, any stored entries with index >= entries[0].Index are
	// discarded first (log truncation on conflict).
	Save(hs *HardState, entries []Entry) error
	// SaveSnapshot durably records snap. Stored entries up to and including
	// snap.Meta.Index are discarded. If the stored log does not contain an
	// entry matching (snap.Meta.Index, snap.Meta.Term), all entries are
	// discarded (paper §7, InstallSnapshot step 6-7).
	SaveSnapshot(snap Snapshot) error
	// Close releases resources.
	Close() error
}

// Bootstrap initialises empty storage with an initial cluster
// configuration. Every founding member must be bootstrapped with the same
// membership: the configuration is written as log entry 1 in term 1, so all
// founders start with identical logs and later joiners learn the founding
// membership through ordinary replication. Bootstrap is a no-op if the
// storage already holds state.
func Bootstrap(s Storage, members Membership) error {
	st, err := s.InitialState()
	if err != nil {
		return fmt.Errorf("bootstrap: %w", err)
	}
	if !st.HardState.IsZero() || st.Snapshot != nil || len(st.Entries) > 0 {
		return nil
	}
	if len(members) == 0 {
		return fmt.Errorf("bootstrap: %w: empty membership", ErrInvalidConfChange)
	}
	data, err := json.Marshal(NewMembership(members...))
	if err != nil {
		return fmt.Errorf("bootstrap: encode membership: %w", err)
	}
	hs := HardState{Term: 1}
	if err := s.Save(&hs, []Entry{{Index: 1, Term: 1, Type: EntryConfig, Data: data}}); err != nil {
		return fmt.Errorf("bootstrap: %w", err)
	}
	return nil
}

// MemoryStorage is a Storage that keeps state in memory. It is safe for
// concurrent use. The simulator uses it to model a disk that survives
// crashes: a "crashed" RawNode is discarded and a new one is created from the
// same MemoryStorage.
type MemoryStorage struct {
	mu      sync.Mutex
	hs      HardState
	snap    *Snapshot
	entries []Entry // entries after snap
}

// NewMemoryStorage returns empty in-memory storage.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

// InitialState implements Storage.
func (s *MemoryStorage) InitialState() (PersistentState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return PersistentState{HardState: s.hs, Snapshot: s.snap, Entries: slices.Clone(s.entries)}, nil
}

// Save implements Storage.
func (s *MemoryStorage) Save(hs *HardState, entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(entries) > 0 {
		s.entries = truncateAppend(s.entries, s.snapIndex(), entries)
	}
	if hs != nil {
		s.hs = *hs
	}
	return nil
}

// SaveSnapshot implements Storage.
func (s *MemoryStorage) SaveSnapshot(snap Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if snap.Meta.Index <= s.snapIndex() && s.snap != nil {
		return nil // never regress to an older snapshot
	}
	s.entries = retainAfterSnapshot(s.entries, s.snapIndex(), snap.Meta)
	cp := snap
	s.snap = &cp
	return nil
}

// Close implements Storage.
func (s *MemoryStorage) Close() error { return nil }

// Entries returns a copy of the persisted log entries (for tests and
// invariant checks).
func (s *MemoryStorage) Entries() []Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.entries)
}

func (s *MemoryStorage) snapIndex() uint64 {
	if s.snap == nil {
		return 0
	}
	return s.snap.Meta.Index
}

// truncateAppend appends ents to log (whose first entry follows snapIndex),
// first dropping any entries at or after ents[0].Index.
func truncateAppend(log []Entry, snapIndex uint64, ents []Entry) []Entry {
	first := ents[0].Index
	switch {
	case first <= snapIndex+1:
		log = log[:0:0]
		for _, e := range ents {
			if e.Index > snapIndex {
				log = append(log, e)
			}
		}
		return log
	case first <= snapIndex+uint64(len(log)):
		k := first - snapIndex - 1
		return append(log[:k:k], ents...)
	default:
		return append(log, ents...)
	}
}

// retainAfterSnapshot returns the entries of log (which follows snapIndex)
// that come after meta.Index, provided log contains a matching entry at
// meta.Index; otherwise it returns nil.
func retainAfterSnapshot(log []Entry, snapIndex uint64, meta SnapshotMeta) []Entry {
	if meta.Index <= snapIndex {
		return log
	}
	k := meta.Index - snapIndex // number of entries covered
	if k > uint64(len(log)) || log[k-1].Term != meta.Term {
		return nil
	}
	return slices.Clone(log[k:])
}
