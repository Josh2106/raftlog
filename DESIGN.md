# raftlog design notes

This document explains the parts of the implementation that are easy to get
subtly wrong, why the code is shaped the way it is, and which test pins each
decision down. Section references are to the extended Raft paper (Ongaro &
Ousterhout, 2014) unless they say "dissertation" (Ongaro, 2014).

## 1. Two layers: a deterministic core and a driver

`raft.RawNode` is a pure state machine. It has no goroutines, timers or
network I/O. Its inputs are `Tick()`, `Step(msg)`, `Propose`, `ReadIndex`,
`ProposeConfChange` and `Compact`; its output is collected with `Ready()`
(messages to send, entries to apply, snapshots to restore, confirmed reads).
The only side effect is calls to a `Storage`.

`raft.Node` wraps a `RawNode` in one goroutine with a ticker, a `Transport`
and a `StateMachine`, and turns the asynchronous core into a blocking,
`context`-aware API.

This split (the same one etcd/raft uses) exists for testing. Because the core
never reads the clock and draws randomness only from a seeded `rand.Rand`,
`package sim` can run five servers in one goroutine on a virtual clock and get
a bit-for-bit reproducible execution for a given seed
(`TestDeterminism`). A failing seed is a perfect bug report. The real
goroutine-based `Node` is still tested separately (`raft/node_test.go`,
`kv/cluster_test.go`), with `goleak` checking that no goroutine outlives a
test.

Determinism needed some discipline: `Membership` is a slice sorted by ID
rather than a map, every loop that emits messages iterates over sorted IDs,
and the simulator's event queue breaks ties on a sequence number instead of
relying on heap order.

## 2. Persistence ordering and group commit

Figure 2 requires `currentTerm`, `votedFor` and the log to be on stable
storage "before responding to RPCs". The core enforces this structurally:
state changes are buffered (`hsDirty`, `unstableFrom`) and `Ready()` flushes
them with a single `Storage.Save` call **before** it returns any message.
There is no code path that can hand out a vote or an AppendEntries
acknowledgement that depends on unsaved state (`TestVoteIsPersistedBeforeResponse`).

Because flushing happens per `Ready` rather than per message, the driver can
apply many inputs and pay for one fsync: `Node.run` drains up to 256 queued
messages and proposals before calling `Ready`. That is classic group commit,
and it is why concurrent proposals on `FileStorage` reach roughly 65x the
throughput of sequential ones in the benchmarks.

One subtle point: the leader counts its own log as replicated
(`matches = append(matches, lastIndex)`) before its own fsync has happened.
This is safe because the commit decision is not observable until the next
`Ready`, which flushes the leader's entries first and only then returns the
newly committed entries and the messages carrying the new commit index.

`InstallSnapshot` and `Compact` flush pending state and save the snapshot
immediately, because the snapshot replaces the log the pending writes refer
to.

## 3. Elections: randomized timeouts, pre-vote, check-quorum

Election timeouts are drawn uniformly from `[ElectionTick, 2*ElectionTick)`
ticks. With the server default of 50 ms ticks that is 500 ms to 1 s.

**Pre-vote** (dissertation §9.6). A follower that times out first becomes a
`PreCandidate` and asks "would you vote for me in term T+1?" without changing
its own term. Peers answer using the normal up-to-date check but do not record
a vote. Only after a majority says yes does the server increment its term and
run a real election. Without this, a server cut off by a partition keeps
incrementing its term, and when it reconnects its huge term forces the
healthy leader to step down (`TestPreVotePreventsDisruption`).

**Check-quorum.** A leader that has not heard from a majority within an
election timeout steps down (`TestCheckQuorumStepsDown`). This keeps a leader
stranded in a minority partition from accepting writes that can never commit.

**Leader stickiness** (dissertation §4.2.3). With check-quorum on, a server
that heard from a leader less than an election timeout ago ignores vote and
pre-vote requests entirely, without adopting the requester's term. This is
what stops a *removed* server (which no longer receives heartbeats) from
disrupting the cluster (`TestRemoveFollower` checks the term stays stable
after removals).

A detail that matters: a granted pre-vote response carries the term the
candidate *would* use, not the voter's term, so the generic "higher term
means step down" rule must not fire on it (`step()` special-cases
`MsgPreVoteResp` with `Reject == false`).

## 4. Replication and flow control

Each follower's `progress` is in one of three states (borrowed from etcd):

- **probe**: the leader does not know where the logs diverge. It sends one
  `MsgApp` and waits for the reply (`paused`).
- **replicate**: the follower is known to match up to `Match`. The leader
  pipelines up to `MaxInflightMsgs` messages and advances `Next`
  optimistically.
- **snapshot**: the follower needs compacted entries; appends pause until the
  snapshot is acknowledged or `ElectionTick` ticks pass.

Two rules keep the optimistic pipeline correct under reordering:

- A rejection whose `PrevLogIndex <= Match` is stale (the follower has since
  accepted something later) and is ignored. In probe state, a rejection for
  anything other than the outstanding probe is ignored.
- An empty `MsgApp` (used to propagate the commit index) is only sent to an
  idle follower. Sent to a follower with entries in flight, it could overtake
  them, fail the consistency check, and knock the follower back to probe.

**A bug the simulator found.** The first version recovered from lost
messages only through rejections: if message *k* is lost, message *k+1* fails
the consistency check and the leader backs up. But if the *last* messages of
a burst are lost and no new proposals arrive, nothing is ever rejected and
replication stalls forever with `Match < lastIndex`. `TestMembershipChurn`
on an unreliable network hung on two seeds. The fix: on a heartbeat response,
if the follower is in replicate state, everything has been sent, and `Match`
has not moved since the previous heartbeat response, the tail was lost and
the leader falls back to probe (`handleHeartbeatResponse`).

Heartbeats are a separate message type (`MsgHeartbeat`) rather than empty
AppendEntries so they never interact with the replication pipeline. They
carry `min(Match, commitIndex)`: telling a follower to commit beyond what it
is known to store would be unsafe, because its log past `Match` might still
contain stale entries from an old term.

## 5. Fast log backtracking (§5.3)

When the consistency check fails, the follower replies with a hint:

- its log is too short: `ConflictTerm = 0`, `ConflictIndex = lastIndex + 1`;
- otherwise: `ConflictTerm` is the term of its entry at `PrevLogIndex`, and
  `ConflictIndex` is the first index it stores for that term.

The leader then searches its own log, at or below `PrevLogIndex`, for the
last entry of `ConflictTerm`:

- If it finds one at index *i*, it retries with `Next = i + 1`. The next
  probe asks the follower about index *i*. If the follower's `ConflictTerm`
  run reaches down to *i*, both logs hold the same term there and therefore,
  by Log Matching, agree on everything up to *i*: one round trip skips the
  whole divergent suffix. If the follower's run starts above *i*, the probe
  fails again with a smaller hint, so the search still terminates.
- If it has no entry from `ConflictTerm`, no index in the follower's
  conflicting run can match, so it skips the run entirely with
  `Next = ConflictIndex`.

The result is clamped to `[Match + 1, PrevLogIndex]` so every rejection makes
progress and the leader never backs up below what is known to match. The
search is bounded by `PrevLogIndex` because only indices below the one that
just failed are candidates.

`TestBacktrackingIsFast` makes a leader accumulate 200 divergent entries in
one term, lets the rest of the cluster commit 200 others, heals the
partition, and checks that the old leader is repaired in fewer than 150
delivered messages; entry-by-entry backtracking would need more than 400.
`TestConflictHint` checks the hint values directly.

## 6. Figure 8: never commit old-term entries by counting

Figure 8 of the paper shows why a leader must not mark an entry from an
earlier term as committed just because a majority stores it: a later leader
whose last log term is higher, but who lacks the entry, can still win an
election and overwrite it. The rule (§5.4.2) is implemented in
`maybeCommit`: find the highest index replicated on a majority, then commit
it only if its term is the current term. Earlier entries are then committed
indirectly by the Log Matching property.

Every new leader appends a no-op (`EntryNoop`) so it has a current-term entry
to commit promptly; without it, old-term entries could stay uncommitted until
a client happens to write.

Random crash tests rarely hit the bad interleaving once no-ops exist, because
the no-op usually travels in the same message as the old entry. So there is a
scripted test, `TestFigure8Scripted`, that reproduces the figure step by step
using partitions, crashes and a message filter that delivers only a prefix of
an AppendEntries batch (which is indistinguishable from the leader having sent
a smaller batch). With the rule removed (`scripts/mutation.sh`,
`figure8-commit-rule`) the test fails: the leader "commits" the old entry,
and the server that later overwrites it is caught by the simulator's Leader
Completeness check. There is also a white-box unit test,
`TestFigure8CommitRule`.

## 7. Follower commit index: "index of last new entry"

Figure 2 says a follower sets `commitIndex = min(leaderCommit, index of last
new entry)`. It is tempting to use the follower's `lastIndex` instead, but the
follower may have stale entries beyond the ones in this message that the
leader has not checked yet (a short, older AppendEntries can arrive after a
longer one). `handleAppend` uses `PrevLogIndex + len(Entries)`.
`TestCommitUsesLastNewEntry` and the `commit-beyond-last-new` mutant cover
this.

The log also refuses to truncate an entry at or below `commitIndex` and
returns `ErrSafety` instead. A correct cluster can never trigger this; it
turns a would-be silent divergence into a loud failure.

## 8. Linearizable reads with ReadIndex (dissertation §6.4)

Reads do not go through the log. The leader:

1. waits until it has committed an entry in its current term (its no-op);
   before that, its `commitIndex` may lag the real one;
2. records `readIndex = commitIndex`;
3. starts a heartbeat *round* (`readSeq++`); heartbeats carry the round
   number and responses echo it;
4. once a majority has acknowledged a round at least as new as the read's,
   it knows it was still leader when the read arrived, and releases a
   `ReadState{ctx, readIndex}`;
5. the driver serves the read once the state machine has applied
   `readIndex`.

Reads queued at the same time share one round, so a burst of reads costs one
heartbeat broadcast. Pending reads are reported in `Ready.DroppedReads` if the
leader steps down, so callers fail fast with `ErrLeadershipLost` instead of
timing out.

Leader leases (§6.4.1) are **not** implemented. A lease saves the heartbeat
round but makes safety depend on bounded clock drift.

An interesting result from mutation testing: with the quorum check in step 4
removed, the linearizability tests *still passed* when pre-vote and
check-quorum were enabled. Check-quorum plus leader stickiness act like an
implicit lease: an isolated leader steps down after one election timeout and
the others cannot elect a replacement until their own timeouts expire, so the
window for a stale read is tiny. The test matrix therefore includes a
`plain-raft+crashes` configuration with both features off, and the workload
occasionally sends requests to a random server (as a client behind a load
balancer would) so that deposed leaders actually receive reads. With those,
the mutant is caught.

## 9. Snapshots and the races around them

The application decides when to snapshot (`SnapshotThreshold` in `Node` and
the simulator). `Compact(index, data)` requires `index <= applied` and records
the configuration in effect at that index, so a server restored from a
snapshot knows the membership even though the config entry is gone.

On receiving `InstallSnapshot` (§7) a follower handles three cases:

- the snapshot is at or below its commit index: it is stale, reply with the
  commit index;
- the follower's log already has the snapshot's last entry (same index and
  term): keep the log, just advance the commit index;
- otherwise: discard the whole log and install the snapshot.

**Snapshot/apply races.** In the MIT lab design, Raft and the service run in
different goroutines, and a snapshot from the leader can race with entries the
service is still applying (hence `CondInstallSnapshot` in older versions of
the lab). Here that race cannot happen by construction: `Ready` hands out the
snapshot and the committed entries together, in order, and the driver applies
them on the same goroutine before calling `Ready` again. A snapshot is never
installed "underneath" an in-progress apply. Proposals whose result was
superseded by an installed snapshot fail with `ErrResultUnknown` (the command
may or may not be in the snapshot).

**Lost snapshots.** A follower in snapshot state does not receive appends. If
the snapshot or its reply is lost, the leader falls back to probe after
`ElectionTick` ticks, which re-sends the snapshot if it is still needed.

**Crash atomicity on disk.** `FileStorage.SaveSnapshot` writes
`snapshot.tmp`, fsyncs, renames it over `snapshot`, then rewrites the WAL to
contain only the HardState and the entries after the snapshot (again via a
temporary file and rename). A crash between the two renames leaves a new
snapshot next to an old WAL; recovery drops WAL entries covered by the
snapshot, or all of them if the WAL disagrees with the snapshot's last term
(`TestFileStorageCrashBetweenSnapshotAndWALRewrite`). Windows cannot rename
over an open file, so the WAL handle is closed first and reopened after.

## 10. Membership changes

Only **single-server** changes are implemented (dissertation §4.1); joint
consensus is not. Each `EntryConfig` carries the complete new membership,
which differs from the current one by exactly one server. The rules that make
this safe:

- A server uses the latest configuration in its log, **committed or not**. On
  log truncation the configuration is recomputed from the log (or the
  snapshot).
- The leader allows one change at a time: a new change is rejected with
  `ErrConfChangeInProgress` while the previous config entry is uncommitted
  (`TestConfChangeOneAtATime`).
- The leader must have committed an entry in its current term before
  proposing a change (`ErrNotReady`). This is the fix for the single-server
  membership bug Ongaro described on the raft-dev list in 2015, where two
  overlapping changes from different terms could produce two disjoint
  majorities.
- A leader that removes itself keeps leading (without counting itself in the
  quorum) until the change commits, then steps down
  (`TestRemoveLeader`).

The cluster is bootstrapped by writing the founding membership as log entry 1
(term 1) on every founder. A server added later starts with an empty log and
no membership, so it never campaigns; it learns the full history, including
the founding configuration, through normal replication or a snapshot
(`TestAddNode`, `TestAddNodeViaSnapshot`). The HTTP transport learns a
sender's address from each incoming batch, so a new server can answer the
leader before it has replicated the configuration that lists its peers.

Known gap: there is no non-voting "learner" catch-up phase. A new server
becomes a voter immediately, so adding a server that is far behind can reduce
availability until it catches up (dissertation §4.2.1).

## 11. Client semantics and exactly-once writes

A proposal is tracked by the `(index, term)` it was assigned. When the entry
at that index is applied, the proposer gets the state machine's result if the
term matches, or `ErrProposalDropped` if a different leader's entry ended up
there. A timeout does **not** mean the write failed; it may still commit.

To make retries safe, every KV write carries `(ClientID, Seq)`. The store
remembers the highest `Seq` applied per client and ignores anything at or
below it (`kv.Store.Apply`). The session table is part of the snapshot;
otherwise a server restored from a snapshot would re-apply a retried write.
The `no-request-dedup` mutant shows the test suite depends on this. The
session table is never garbage-collected (see "What's not implemented" in the
README).

## 12. The simulator

`sim.Cluster` holds a priority queue of events (ticks, message deliveries,
scheduled client actions) ordered by virtual time and then by a sequence
number. Each delivery or tick touches exactly one node, after which that
node's `Ready` is processed: entries are applied to a `kv.Store`, messages are
pushed through the fault model (partition check at send and at delivery,
random drop, duplication, uniform latency, occasional long delays), and the
invariants are checked.

Checked continuously, against Figure 3 of the paper:

| Property | Where |
|---|---|
| Election Safety: at most one leader per term | `checkLeader` on every `Ready` |
| Leader Completeness: a new leader holds every entry anyone has applied | `checkLeader`, first time a leader is seen in a term |
| State Machine Safety: no two servers apply different entries at one index | `checkApplied` on every applied entry |
| Log Matching | `CheckLogMatching`, at the end of every test |
| Apply order: entries applied exactly once, in order, with no gaps | `processReady` |

A "crash" discards the `RawNode` and the state machine and keeps the
`MemoryStorage`, which plays the role of the disk; a "restart" builds a new
`RawNode` from it. Because `Storage` writes are synchronous and happen before
messages are released, crashing at any event boundary is equivalent to
crashing at any instant.

## 13. The linearizability checker

`package lincheck` implements the Wing & Gong search with Lowe's
memoization: walk the history's call/return events in time order, try to
linearize any operation whose call has been seen, backtrack when a return is
reached for an operation that has not been linearized, and cache
`(set of linearized operations, model state)` pairs that are known dead ends.
The history is partitioned per key first (P-compositionality), which keeps
each search small. This follows the approach of Anish Athalye's Porcupine;
the code is an independent implementation.

Writes that never got a reply are included with an infinite return time
(they may or may not have happened); reads that never got a reply are
dropped. Two negative controls make sure the checker is not vacuous:
`lincheck` unit tests with known-illegal histories, and
`TestCheckerCatchesStaleReads`, which serves reads from local state without
ReadIndex and must be flagged.

## 14. On-disk format

```
wal       | len u32 | crc32c u32 | type u8 | payload |  ...
            type 1: HardState  (term u64, vote u64)
            type 2: Entries    (count u32, then index u64, term u64,
                                type u8, dataLen u32, data)
snapshot  | crc32c u32 | metaLen u32 | meta (JSON) | data |
```

Each `Save` is one `write` followed by one `fsync`. On open, a record that is
cut short or fails its checksum *and is the last record in the file* is a
torn write from a crash and is truncated. A checksum failure anywhere else is
reported as `ErrCorrupt`, because silently dropping it could lose
acknowledged data (`TestFileStorageTornTail`,
`TestFileStorageDetectsMidFileCorruption`).
