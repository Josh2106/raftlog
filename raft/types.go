package raft

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// NodeID identifies a server in the cluster. The zero value, None, is never a
// valid server ID.
type NodeID uint64

// None is the zero NodeID, used to mean "no leader" or "no vote".
const None NodeID = 0

// EntryType distinguishes application commands from internal entries.
type EntryType uint8

const (
	// EntryNormal carries an opaque application command.
	EntryNormal EntryType = iota
	// EntryNoop is appended by every new leader so that it can commit an
	// entry from its own term (paper §8, needed for ReadIndex and for the
	// Figure 8 commitment rule to make progress).
	EntryNoop
	// EntryConfig carries a complete, JSON-encoded Membership. It takes
	// effect as soon as it is appended to a log, not when it commits
	// (dissertation §4.1).
	EntryConfig
)

func (t EntryType) String() string {
	switch t {
	case EntryNormal:
		return "normal"
	case EntryNoop:
		return "noop"
	case EntryConfig:
		return "config"
	default:
		return fmt.Sprintf("EntryType(%d)", uint8(t))
	}
}

// Entry is a single log entry.
type Entry struct {
	Index uint64    `json:"index"`
	Term  uint64    `json:"term"`
	Type  EntryType `json:"type,omitempty"`
	Data  []byte    `json:"data,omitempty"`
}

// HardState is the state that Raft requires to be durable before responding
// to RPCs (Figure 2, "Persistent state on all servers"). The log itself is
// persisted separately. commitIndex is volatile, as in the paper.
type HardState struct {
	Term uint64 `json:"term"`
	Vote NodeID `json:"vote"`
}

// IsZero reports whether hs is the zero HardState.
func (hs HardState) IsZero() bool { return hs == HardState{} }

// Member is a voting server and the address at which peers reach it.
type Member struct {
	ID   NodeID `json:"id"`
	Addr string `json:"addr"`
}

// Membership is the set of voting servers, sorted by ID. It is kept sorted so
// that iteration order (and therefore message order) is deterministic.
type Membership []Member

// NewMembership returns a sorted copy of members.
func NewMembership(members ...Member) Membership {
	m := slices.Clone(Membership(members))
	slices.SortFunc(m, func(a, b Member) int { return cmp.Compare(a.ID, b.ID) })
	return m
}

// Contains reports whether id is a member.
func (m Membership) Contains(id NodeID) bool {
	_, ok := m.find(id)
	return ok
}

// Addr returns the address of id, or "" if id is not a member.
func (m Membership) Addr(id NodeID) string {
	if i, ok := m.find(id); ok {
		return m[i].Addr
	}
	return ""
}

func (m Membership) find(id NodeID) (int, bool) {
	return slices.BinarySearchFunc(m, id, func(e Member, t NodeID) int { return cmp.Compare(e.ID, t) })
}

// IDs returns the member IDs in ascending order.
func (m Membership) IDs() []NodeID {
	ids := make([]NodeID, len(m))
	for i, e := range m {
		ids[i] = e.ID
	}
	return ids
}

// Quorum returns the number of votes required for a majority.
func (m Membership) Quorum() int { return len(m)/2 + 1 }

// With returns a copy of m with member added (or its address updated).
func (m Membership) With(member Member) Membership {
	return NewMembership(append(m.Without(member.ID), member)...)
}

// Without returns a copy of m with id removed.
func (m Membership) Without(id NodeID) Membership {
	out := make(Membership, 0, len(m))
	for _, e := range m {
		if e.ID != id {
			out = append(out, e)
		}
	}
	return out
}

// Equal reports whether two memberships are identical.
func (m Membership) Equal(o Membership) bool { return slices.Equal(m, o) }

func (m Membership) String() string {
	parts := make([]string, len(m))
	for i, e := range m {
		parts[i] = fmt.Sprintf("%d=%s", e.ID, e.Addr)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

// SnapshotMeta describes the log prefix a snapshot replaces.
type SnapshotMeta struct {
	// Index and Term identify the last log entry included in the snapshot.
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	// Membership is the configuration as of Index.
	Membership Membership `json:"membership"`
}

// Snapshot is a point-in-time image of the application state machine.
type Snapshot struct {
	Meta SnapshotMeta `json:"meta"`
	Data []byte       `json:"data,omitempty"`
}

// MsgType enumerates the messages exchanged between servers. Raft's RPCs are
// modelled as asynchronous request/response message pairs.
type MsgType uint8

// Message types. AppendEntries is split into MsgApp (log replication) and
// MsgHeartbeat (leadership assertion and ReadIndex confirmation) so that
// heartbeats never interfere with the replication pipeline.
const (
	MsgVote MsgType = iota + 1
	MsgVoteResp
	MsgPreVote
	MsgPreVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnap
	MsgSnapResp
)

var msgTypeNames = [...]string{
	MsgVote:          "MsgVote",
	MsgVoteResp:      "MsgVoteResp",
	MsgPreVote:       "MsgPreVote",
	MsgPreVoteResp:   "MsgPreVoteResp",
	MsgApp:           "MsgApp",
	MsgAppResp:       "MsgAppResp",
	MsgHeartbeat:     "MsgHeartbeat",
	MsgHeartbeatResp: "MsgHeartbeatResp",
	MsgSnap:          "MsgSnap",
	MsgSnapResp:      "MsgSnapResp",
}

func (t MsgType) String() string {
	if int(t) < len(msgTypeNames) && msgTypeNames[t] != "" {
		return msgTypeNames[t]
	}
	return fmt.Sprintf("MsgType(%d)", uint8(t))
}

// IsResponse reports whether t is a response message.
func (t MsgType) IsResponse() bool {
	switch t {
	case MsgVoteResp, MsgPreVoteResp, MsgAppResp, MsgHeartbeatResp, MsgSnapResp:
		return true
	}
	return false
}

// Message is a single Raft message. Only the fields relevant to Type are set.
type Message struct {
	Type MsgType `json:"type"`
	From NodeID  `json:"from"`
	To   NodeID  `json:"to"`
	Term uint64  `json:"term"`

	// MsgVote / MsgPreVote: the candidate's last log position.
	LastLogIndex uint64 `json:"last_log_index,omitempty"`
	LastLogTerm  uint64 `json:"last_log_term,omitempty"`

	// MsgApp: consistency-check position, new entries, leader commit.
	// MsgAppResp echoes PrevLogIndex on rejection so that stale rejections
	// can be recognised and ignored.
	PrevLogIndex uint64  `json:"prev_log_index,omitempty"`
	PrevLogTerm  uint64  `json:"prev_log_term,omitempty"`
	Entries      []Entry `json:"entries,omitempty"`
	Commit       uint64  `json:"commit,omitempty"`

	// Reject is set on negative responses.
	Reject bool `json:"reject,omitempty"`
	// MatchIndex is the highest index known to match the leader's log
	// (MsgAppResp and MsgSnapResp on success).
	MatchIndex uint64 `json:"match_index,omitempty"`
	// ConflictIndex/ConflictTerm implement fast log backtracking (§5.3):
	// on rejection the follower reports the term of its conflicting entry
	// and the first index it stores for that term, or its log length if it
	// is simply too short (ConflictTerm == 0).
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
	ConflictTerm  uint64 `json:"conflict_term,omitempty"`

	// Seq is the ReadIndex round carried by heartbeats and echoed back.
	Seq uint64 `json:"seq,omitempty"`

	// Snapshot is set on MsgSnap (InstallSnapshot).
	Snapshot *Snapshot `json:"snapshot,omitempty"`
}

func (m Message) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %d->%d t%d", m.Type, m.From, m.To, m.Term)
	switch m.Type {
	case MsgVote, MsgPreVote:
		fmt.Fprintf(&b, " last=%d/t%d", m.LastLogIndex, m.LastLogTerm)
	case MsgApp:
		fmt.Fprintf(&b, " prev=%d/t%d n=%d commit=%d", m.PrevLogIndex, m.PrevLogTerm, len(m.Entries), m.Commit)
	case MsgAppResp:
		if m.Reject {
			fmt.Fprintf(&b, " reject prev=%d conflict=%d/t%d", m.PrevLogIndex, m.ConflictIndex, m.ConflictTerm)
		} else {
			fmt.Fprintf(&b, " match=%d", m.MatchIndex)
		}
	case MsgVoteResp, MsgPreVoteResp:
		fmt.Fprintf(&b, " reject=%v", m.Reject)
	case MsgHeartbeat:
		fmt.Fprintf(&b, " commit=%d seq=%d", m.Commit, m.Seq)
	case MsgHeartbeatResp:
		fmt.Fprintf(&b, " seq=%d", m.Seq)
	case MsgSnap:
		if m.Snapshot != nil {
			fmt.Fprintf(&b, " snap=%d/t%d", m.Snapshot.Meta.Index, m.Snapshot.Meta.Term)
		}
	case MsgSnapResp:
		fmt.Fprintf(&b, " match=%d", m.MatchIndex)
	}
	return b.String()
}

// Role is the role a server currently plays.
type Role uint8

// Server roles. PreCandidate is the pre-vote phase that precedes a real
// candidacy.
const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("Role(%d)", uint8(r))
	}
}

// MarshalText implements encoding.TextMarshaler so roles render as strings in
// JSON status output.
func (r Role) MarshalText() ([]byte, error) { return []byte(r.String()), nil }

// UnmarshalText implements encoding.TextUnmarshaler.
func (r *Role) UnmarshalText(b []byte) error {
	for _, c := range []Role{Follower, PreCandidate, Candidate, Leader} {
		if c.String() == string(b) {
			*r = c
			return nil
		}
	}
	return fmt.Errorf("raft: unknown role %q", b)
}

// ReadState confirms a ReadIndex request: once the local state machine has
// applied Index, a read issued when the request was made is linearizable.
type ReadState struct {
	Ctx   uint64
	Index uint64
}

// SoftState is volatile state that is useful for observability and for
// routing client requests.
type SoftState struct {
	Term uint64
	Role Role
	Lead NodeID
}

// ConfChangeType is the kind of single-server membership change.
type ConfChangeType uint8

// Membership change kinds.
const (
	AddNode ConfChangeType = iota + 1
	RemoveNode
)

// ConfChange requests adding or removing exactly one voting server.
type ConfChange struct {
	Type   ConfChangeType
	NodeID NodeID
	Addr   string
}
