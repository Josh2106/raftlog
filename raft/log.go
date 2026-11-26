package raft

import "fmt"

// raftLog is the in-memory view of the replicated log: a snapshot boundary
// followed by a contiguous slice of entries. It mirrors what has been (or is
// about to be) written to Storage.
//
// Invariant: entries[i].Index == snapIndex + 1 + i.
type raftLog struct {
	snapIndex uint64 // index of the last entry covered by the snapshot
	snapTerm  uint64 // term of that entry
	entries   []Entry

	commit  uint64 // highest index known to be committed
	applied uint64 // highest index handed to the application via Ready
}

func newRaftLog(snap *SnapshotMeta, ents []Entry) *raftLog {
	l := &raftLog{}
	if snap != nil {
		l.snapIndex, l.snapTerm = snap.Index, snap.Term
		l.commit, l.applied = snap.Index, snap.Index
	}
	for _, e := range ents {
		if e.Index <= l.snapIndex {
			continue
		}
		l.entries = append(l.entries, e)
	}
	return l
}

func (l *raftLog) firstIndex() uint64 { return l.snapIndex + 1 }

func (l *raftLog) lastIndex() uint64 { return l.snapIndex + uint64(len(l.entries)) }

func (l *raftLog) lastTerm() uint64 {
	t, _ := l.term(l.lastIndex())
	return t
}

// term returns the term of entry i. ok is false if i is compacted (strictly
// below the snapshot boundary) or beyond the end of the log. Index 0 always
// has term 0.
func (l *raftLog) term(i uint64) (t uint64, ok bool) {
	switch {
	case i == l.snapIndex:
		return l.snapTerm, true
	case i < l.snapIndex || i > l.lastIndex():
		return 0, false
	default:
		return l.entries[i-l.snapIndex-1].Term, true
	}
}

func (l *raftLog) matchTerm(i, t uint64) bool {
	lt, ok := l.term(i)
	return ok && lt == t
}

// entry returns entry i, which must be in [firstIndex, lastIndex].
func (l *raftLog) entry(i uint64) Entry { return l.entries[i-l.snapIndex-1] }

// slice returns entries in [lo, hi). The result has its capacity clipped so
// callers (and in-flight messages) can never observe later writes to the
// backing array.
func (l *raftLog) slice(lo, hi uint64) []Entry {
	if lo < l.firstIndex() || hi > l.lastIndex()+1 || lo >= hi {
		return nil
	}
	a, b := lo-l.snapIndex-1, hi-l.snapIndex-1
	return l.entries[a:b:b]
}

// isUpToDate implements the election restriction (§5.4.1): a candidate's log
// is at least as up-to-date as ours if its last term is higher, or the terms
// are equal and its log is at least as long.
func (l *raftLog) isUpToDate(lastIndex, lastTerm uint64) bool {
	ourTerm := l.lastTerm()
	return lastTerm > ourTerm || (lastTerm == ourTerm && lastIndex >= l.lastIndex())
}

// append adds entries produced by the leader itself.
func (l *raftLog) append(ents ...Entry) { l.entries = append(l.entries, ents...) }

// maybeAppend applies the receiver side of AppendEntries (Figure 2, steps
// 3-4) for entries following a matched prevIndex. It returns the index of
// the first entry that was written (so the caller knows what to persist), or
// 0 if nothing changed. Truncating a committed entry is a safety violation.
func (l *raftLog) maybeAppend(ents []Entry) (firstNew uint64, err error) {
	for i, e := range ents {
		if e.Index <= l.snapIndex {
			continue // covered by the snapshot, therefore committed and equal
		}
		if t, ok := l.term(e.Index); ok && t == e.Term {
			continue // already have it
		}
		// e is new or conflicts with our entry at e.Index.
		if e.Index <= l.commit {
			return 0, fmt.Errorf("%w: truncating committed entry %d (commit=%d)", ErrSafety, e.Index, l.commit)
		}
		if e.Index <= l.lastIndex() {
			// Truncate the conflicting suffix. The three-index slice forces
			// append to allocate, so slices of the old suffix handed out
			// earlier (e.g. in unsent messages) stay intact.
			k := e.Index - l.snapIndex - 1
			l.entries = l.entries[:k:k]
		}
		l.entries = append(l.entries, ents[i:]...)
		return e.Index, nil
	}
	return 0, nil
}

// lastIndexOfTerm returns the largest index <= from whose term is t, or 0 if
// there is none in the uncompacted log.
func (l *raftLog) lastIndexOfTerm(t, from uint64) uint64 {
	if from > l.lastIndex() {
		from = l.lastIndex()
	}
	for i := from; i >= l.firstIndex(); i-- {
		et := l.entry(i).Term
		if et == t {
			return i
		}
		if et < t {
			break // terms are monotonic in the log
		}
	}
	if l.snapTerm == t && l.snapIndex <= from && l.snapIndex > 0 {
		return l.snapIndex
	}
	return 0
}

// firstIndexOfTerm returns the first index in the uncompacted log whose term
// equals the term of entry i (which must exist).
func (l *raftLog) firstIndexOfTerm(i uint64) uint64 {
	t, _ := l.term(i)
	for i > l.firstIndex() && l.entry(i-1).Term == t {
		i--
	}
	return i
}

// compact discards entries up to and including index, which must be in the
// log.
func (l *raftLog) compact(index, term uint64) {
	if index <= l.snapIndex {
		return
	}
	k := index - l.snapIndex
	rest := make([]Entry, len(l.entries)-int(k))
	copy(rest, l.entries[k:])
	l.entries = rest
	l.snapIndex, l.snapTerm = index, term
}

// restore replaces the log with a snapshot boundary (InstallSnapshot when
// the follower's log does not contain the snapshot's last entry).
func (l *raftLog) restore(meta SnapshotMeta) {
	l.entries = nil
	l.snapIndex, l.snapTerm = meta.Index, meta.Term
	l.commit = meta.Index
	l.applied = meta.Index
}
