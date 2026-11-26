package raft

import (
	"errors"
	"testing"
)

func ents(terms ...uint64) []Entry {
	out := make([]Entry, len(terms))
	for i, t := range terms {
		out[i] = Entry{Index: uint64(i + 1), Term: t}
	}
	return out
}

func TestLogTermAndBounds(t *testing.T) {
	l := newRaftLog(nil, ents(1, 1, 2))
	if l.lastIndex() != 3 || l.lastTerm() != 2 || l.firstIndex() != 1 {
		t.Fatalf("bad bounds: last=%d lastTerm=%d first=%d", l.lastIndex(), l.lastTerm(), l.firstIndex())
	}
	if tm, ok := l.term(0); !ok || tm != 0 {
		t.Fatalf("term(0) = %d, %v", tm, ok)
	}
	if _, ok := l.term(4); ok {
		t.Fatal("term beyond end should be unknown")
	}
	if got := l.slice(2, 4); len(got) != 2 || got[0].Index != 2 || cap(got) != 2 {
		t.Fatalf("slice(2,4) = %v (cap %d)", got, cap(got))
	}
}

func TestLogMaybeAppendTruncatesConflicts(t *testing.T) {
	l := newRaftLog(nil, ents(1, 1, 1, 1))
	old := l.slice(3, 5) // e.g. held by an unsent message
	first, err := l.maybeAppend([]Entry{{Index: 3, Term: 2}, {Index: 4, Term: 2}, {Index: 5, Term: 2}})
	if err != nil || first != 3 {
		t.Fatalf("maybeAppend = %d, %v", first, err)
	}
	if l.lastIndex() != 5 || l.entry(3).Term != 2 {
		t.Fatalf("log after truncate: %+v", l.entries)
	}
	if old[0].Term != 1 {
		t.Fatal("truncation mutated a previously returned slice")
	}
	// Re-appending the same entries is a no-op.
	if first, err := l.maybeAppend([]Entry{{Index: 4, Term: 2}}); err != nil || first != 0 {
		t.Fatalf("idempotent append = %d, %v", first, err)
	}
	// A stale, shorter message must not truncate the newer suffix.
	if first, _ := l.maybeAppend([]Entry{{Index: 3, Term: 2}}); first != 0 || l.lastIndex() != 5 {
		t.Fatalf("stale append truncated the log to %d", l.lastIndex())
	}
}

func TestLogRefusesToTruncateCommitted(t *testing.T) {
	l := newRaftLog(nil, ents(1, 1, 1))
	l.commit = 2
	_, err := l.maybeAppend([]Entry{{Index: 2, Term: 5}})
	if !errors.Is(err, ErrSafety) {
		t.Fatalf("got %v, want ErrSafety", err)
	}
}

func TestLogTermSearch(t *testing.T) {
	l := newRaftLog(nil, ents(1, 1, 2, 2, 2, 4))
	if got := l.lastIndexOfTerm(2, 6); got != 5 {
		t.Fatalf("lastIndexOfTerm(2) = %d, want 5", got)
	}
	if got := l.lastIndexOfTerm(3, 6); got != 0 {
		t.Fatalf("lastIndexOfTerm(3) = %d, want 0", got)
	}
	if got := l.firstIndexOfTerm(5); got != 3 {
		t.Fatalf("firstIndexOfTerm(5) = %d, want 3", got)
	}
}

func TestLogCompactAndRestore(t *testing.T) {
	l := newRaftLog(nil, ents(1, 1, 2, 2))
	l.applied, l.commit = 4, 4
	l.compact(3, 2)
	if l.firstIndex() != 4 || l.lastIndex() != 4 {
		t.Fatalf("after compact: first=%d last=%d", l.firstIndex(), l.lastIndex())
	}
	if tm, ok := l.term(3); !ok || tm != 2 {
		t.Fatalf("snapshot boundary term = %d, %v", tm, ok)
	}
	if _, ok := l.term(2); ok {
		t.Fatal("compacted index should be unknown")
	}
	l.restore(SnapshotMeta{Index: 10, Term: 3})
	if l.lastIndex() != 10 || l.commit != 10 || len(l.entries) != 0 {
		t.Fatalf("after restore: last=%d commit=%d", l.lastIndex(), l.commit)
	}
}

func TestUpToDate(t *testing.T) {
	l := newRaftLog(nil, ents(1, 2, 2))
	cases := []struct {
		idx, term uint64
		want      bool
	}{
		{3, 2, true}, {4, 2, true}, {2, 2, false}, {1, 3, true}, {10, 1, false},
	}
	for _, c := range cases {
		if got := l.isUpToDate(c.idx, c.term); got != c.want {
			t.Errorf("isUpToDate(%d, %d) = %v, want %v", c.idx, c.term, got, c.want)
		}
	}
}
