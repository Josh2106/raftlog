package raft

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// storageFactory opens storage; reopen simulates a crash and restart (for
// MemoryStorage it returns the same object, since memory models the disk in
// the simulator).
type storageFactory struct {
	name   string
	open   func(t *testing.T) Storage
	reopen func(t *testing.T, s Storage) Storage
}

func factories() []storageFactory {
	return []storageFactory{
		{
			name:   "memory",
			open:   func(t *testing.T) Storage { return NewMemoryStorage() },
			reopen: func(t *testing.T, s Storage) Storage { return s },
		},
		{
			name: "file",
			open: func(t *testing.T) Storage {
				s, err := OpenFileStorage(t.TempDir())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { s.Close() })
				return s
			},
			reopen: func(t *testing.T, s Storage) Storage {
				fs := s.(*FileStorage)
				if err := fs.Close(); err != nil {
					t.Fatal(err)
				}
				ns, err := OpenFileStorage(fs.dir)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { ns.Close() })
				return ns
			},
		},
	}
}

func mustState(t *testing.T, s Storage) PersistentState {
	t.Helper()
	st, err := s.InitialState()
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func entryTerms(es []Entry) []uint64 {
	out := make([]uint64, len(es))
	for i, e := range es {
		out[i] = e.Term
	}
	return out
}

func equalTerms(a []uint64, b ...uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestStorageConformance(t *testing.T) {
	for _, f := range factories() {
		t.Run(f.name, func(t *testing.T) {
			t.Run("SaveAndTruncate", func(t *testing.T) {
				s := f.open(t)
				hs := HardState{Term: 3, Vote: 2}
				if err := s.Save(&hs, ents(1, 1, 2, 3)); err != nil {
					t.Fatal(err)
				}
				// Conflict at index 3: entries 3.. are replaced.
				if err := s.Save(nil, []Entry{{Index: 3, Term: 3, Data: []byte("x")}}); err != nil {
					t.Fatal(err)
				}
				s = f.reopen(t, s)
				st := mustState(t, s)
				if st.HardState != hs {
					t.Fatalf("hardstate = %+v", st.HardState)
				}
				if !equalTerms(entryTerms(st.Entries), 1, 1, 3) || string(st.Entries[2].Data) != "x" {
					t.Fatalf("entries = %+v", st.Entries)
				}
			})
			t.Run("SnapshotRetainsMatchingSuffix", func(t *testing.T) {
				s := f.open(t)
				if err := s.Save(&HardState{Term: 2}, ents(1, 1, 2, 2, 2)); err != nil {
					t.Fatal(err)
				}
				snap := Snapshot{Meta: SnapshotMeta{Index: 3, Term: 2, Membership: NewMembership(Member{ID: 1, Addr: "a"})}, Data: []byte("state")}
				if err := s.SaveSnapshot(snap); err != nil {
					t.Fatal(err)
				}
				s = f.reopen(t, s)
				st := mustState(t, s)
				if st.Snapshot == nil || st.Snapshot.Meta.Index != 3 || string(st.Snapshot.Data) != "state" ||
					!st.Snapshot.Meta.Membership.Equal(snap.Meta.Membership) {
					t.Fatalf("snapshot = %+v", st.Snapshot)
				}
				if len(st.Entries) != 2 || st.Entries[0].Index != 4 {
					t.Fatalf("entries after snapshot = %+v", st.Entries)
				}
				if st.HardState.Term != 2 {
					t.Fatalf("hardstate lost across compaction: %+v", st.HardState)
				}
				// Appending after compaction continues the log.
				if err := s.Save(nil, []Entry{{Index: 6, Term: 2}}); err != nil {
					t.Fatal(err)
				}
				s = f.reopen(t, s)
				if st := mustState(t, s); len(st.Entries) != 3 {
					t.Fatalf("entries = %+v", st.Entries)
				}
			})
			t.Run("SnapshotDiscardsMismatchedLog", func(t *testing.T) {
				s := f.open(t)
				if err := s.Save(&HardState{Term: 2}, ents(1, 1, 1)); err != nil {
					t.Fatal(err)
				}
				if err := s.SaveSnapshot(Snapshot{Meta: SnapshotMeta{Index: 2, Term: 5}}); err != nil {
					t.Fatal(err)
				}
				s = f.reopen(t, s)
				if st := mustState(t, s); len(st.Entries) != 0 {
					t.Fatalf("mismatched entries kept: %+v", st.Entries)
				}
			})
			t.Run("Bootstrap", func(t *testing.T) {
				s := f.open(t)
				m := NewMembership(Member{ID: 2, Addr: "b"}, Member{ID: 1, Addr: "a"})
				if err := Bootstrap(s, m); err != nil {
					t.Fatal(err)
				}
				if err := Bootstrap(s, NewMembership(Member{ID: 9})); err != nil {
					t.Fatal(err) // no-op on non-empty storage
				}
				st := mustState(t, s)
				if len(st.Entries) != 1 || st.Entries[0].Type != EntryConfig {
					t.Fatalf("bootstrap entries = %+v", st.Entries)
				}
				got, err := DecodeMembership(st.Entries[0].Data)
				if err != nil || !got.Equal(m) {
					t.Fatalf("bootstrap membership = %v, %v", got, err)
				}
			})
		})
	}
}

func TestFileStorageTornTail(t *testing.T) {
	dir := t.TempDir()
	s, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Save(&HardState{Term: 1}, ents(1, 1, 1)); err != nil {
		t.Fatal(err)
	}
	if err := s.Save(nil, []Entry{{Index: 4, Term: 1, Data: []byte("last")}}); err != nil {
		t.Fatal(err)
	}
	s.Close()

	// Simulate a crash mid-write: chop the final record in half.
	path := filepath.Join(dir, walName)
	info, _ := os.Stat(path)
	if err := os.Truncate(path, info.Size()-10); err != nil {
		t.Fatal(err)
	}
	s, err = OpenFileStorage(dir)
	if err != nil {
		t.Fatalf("open after torn write: %v", err)
	}
	st := mustState(t, s)
	if len(st.Entries) != 3 {
		t.Fatalf("expected the torn record to be dropped, got %d entries", len(st.Entries))
	}
	// The log is writable again and the torn bytes are gone.
	if err := s.Save(nil, []Entry{{Index: 4, Term: 2}}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err = OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if st := mustState(t, s); len(st.Entries) != 4 || st.Entries[3].Term != 2 {
		t.Fatalf("entries after recovery = %+v", st.Entries)
	}
}

func TestFileStorageTornChecksumAtTail(t *testing.T) {
	dir := t.TempDir()
	s, _ := OpenFileStorage(dir)
	_ = s.Save(&HardState{Term: 1}, ents(1, 1))
	s.Close()
	path := filepath.Join(dir, walName)
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 0xff // flip a bit in the last record's payload
	_ = os.WriteFile(path, data, 0o644)
	s, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatalf("a bad final record should be treated as torn, got %v", err)
	}
	defer s.Close()
	// Save writes the entries record before the HardState record, so the
	// torn HardState is dropped and the entries survive.
	if st := mustState(t, s); !st.HardState.IsZero() || len(st.Entries) != 2 {
		t.Fatalf("unexpected state after torn tail: %+v", st)
	}
}

func TestFileStorageDetectsMidFileCorruption(t *testing.T) {
	dir := t.TempDir()
	s, _ := OpenFileStorage(dir)
	_ = s.Save(nil, []Entry{{Index: 1, Term: 1, Data: []byte("aaaaaaaa")}})
	_ = s.Save(nil, []Entry{{Index: 2, Term: 1, Data: []byte("bbbbbbbb")}})
	s.Close()
	path := filepath.Join(dir, walName)
	data, _ := os.ReadFile(path)
	data[recHeaderLen+10] ^= 0xff // corrupt the first record
	_ = os.WriteFile(path, data, 0o644)
	if _, err := OpenFileStorage(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}

func TestFileStorageCrashBetweenSnapshotAndWALRewrite(t *testing.T) {
	dir := t.TempDir()
	s, _ := OpenFileStorage(dir)
	_ = s.Save(&HardState{Term: 2, Vote: 1}, ents(1, 1, 2, 2))
	// Write only the snapshot file, as if we crashed before the WAL was
	// rewritten.
	if err := s.writeSnapshotFile(Snapshot{Meta: SnapshotMeta{Index: 2, Term: 1}, Data: []byte("s")}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	st := mustState(t, s)
	if st.Snapshot == nil || st.Snapshot.Meta.Index != 2 {
		t.Fatalf("snapshot = %+v", st.Snapshot)
	}
	if len(st.Entries) != 2 || st.Entries[0].Index != 3 || st.HardState.Vote != 1 {
		t.Fatalf("state = %+v", st)
	}
}

func TestFileStorageCorruptSnapshot(t *testing.T) {
	dir := t.TempDir()
	s, _ := OpenFileStorage(dir)
	_ = s.Save(nil, ents(1, 1))
	_ = s.SaveSnapshot(Snapshot{Meta: SnapshotMeta{Index: 1, Term: 1}, Data: []byte("hello")})
	s.Close()
	path := filepath.Join(dir, snapName)
	data, _ := os.ReadFile(path)
	data[len(data)-1] ^= 1
	_ = os.WriteFile(path, data, 0o644)
	if _, err := OpenFileStorage(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("got %v, want ErrCorrupt", err)
	}
}
