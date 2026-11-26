# raftlog

[![CI](https://github.com/Josh2106/raftlog/actions/workflows/ci.yml/badge.svg)](https://github.com/Josh2106/raftlog/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/Josh2106/raftlog.svg)](https://pkg.go.dev/github.com/Josh2106/raftlog)

A from-scratch implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf)
in Go, a replicated key-value store built on it, and a **deterministic
simulator** that runs the cluster on a virtual clock and a hostile network
while checking Raft's safety properties on every step and the KV history for
linearizability.

- **Core Raft**: leader election with randomized timeouts, **pre-vote** and
  **check-quorum**; log replication with pipelining and **fast backtracking**
  (conflict term/index); the Figure 8 commit rule; durable state through a
  `Storage` interface (in-memory and a **CRC-checked, fsync'd WAL**); **log
  compaction** with InstallSnapshot; **single-server membership changes**;
  **linearizable reads via ReadIndex**.
- **Deterministic simulation**: message delay, loss, duplication, reordering,
  partitions, crash/restart with persisted state, all driven by one seeded
  RNG. Any failure replays exactly from its seed.
- **Verification**: tests modelled on MIT 6.5840 (6.824) Labs 3A-3D, a
  scripted reproduction of the paper's Figure 8, a Porcupine-style
  **linearizability checker**, and a **mutation-testing script** that breaks
  six safety rules one at a time and confirms the suite catches every one.
- **raftkv**: a 3- or 5-node KV server over HTTP/JSON with a CLI
  (`raftkvctl`), leader redirects, exactly-once retries, `/status` and
  Prometheus-style `/metrics`.

Dependencies: the standard library only (plus `go.uber.org/goleak` in tests).

---

## Contents

- [Quick start](#quick-start)
- [Walkthrough: kill the leader](#walkthrough-kill-the-leader)
- [Architecture](#architecture)
- [Safety properties and the tests that check them](#safety-properties-and-the-tests-that-check-them)
- [Testing](#testing)
- [Benchmarks](#benchmarks)
- [What is not implemented](#what-is-not-implemented)
- [Project layout](#project-layout)
- [References](#references)

Deeper notes on the tricky parts (Figure 8, backtracking, ReadIndex, snapshot
races, membership) are in [DESIGN.md](DESIGN.md).

## Quick start

Requires Go 1.24 or newer.

```sh
git clone https://github.com/Josh2106/raftlog && cd raftlog
go test ./...                    # unit, simulation and integration tests
scripts/cluster.sh start 3       # build and start 3 servers on :7001-:7003
bin/raftkvctl put greeting hello
bin/raftkvctl get greeting
scripts/cluster.sh status
scripts/cluster.sh stop
```

On Windows without Git Bash, use `.\scripts\cluster.ps1 start` (and `status`,
`kill -Id 1`, `restart -Id 1`, `stop`, `clean`) and `bin\raftkvctl.exe`.

To run servers by hand:

```sh
go build -o bin/ ./cmd/...
PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
bin/raftkv --id 1 --peers $PEERS --data-dir data/1 &
bin/raftkv --id 2 --peers $PEERS --data-dir data/2 &
bin/raftkv --id 3 --peers $PEERS --data-dir data/3 &
```

`--peers` bootstraps an empty data directory; after that, membership comes
from the replicated log. Other flags: `--addr` (listen address, defaults to
this server's entry in `--peers`), `--join` (start empty and wait to be
added), `--tick` (default 50ms; the election timeout is 10-20 ticks),
`--snapshot-threshold` (default 1000 entries), `--log-level`.

The API is plain HTTP, so curl works too:

```sh
curl -L -X PUT -d bar http://127.0.0.1:7001/kv/foo   # followers redirect to the leader (307)
curl -L http://127.0.0.1:7002/kv/foo                 # linearizable read (ReadIndex on the leader)
curl "http://127.0.0.1:7003/kv/foo?stale=true"       # local, possibly stale read on any server
curl -X DELETE -L http://127.0.0.1:7001/kv/foo
curl http://127.0.0.1:7001/status                    # term, role, commit/applied, peers' matchIndex
curl http://127.0.0.1:7001/metrics                   # Prometheus text format
```

Membership changes, one server at a time:

```sh
bin/raftkv --id 4 --addr 127.0.0.1:7004 --join --data-dir data/4 &
bin/raftkvctl member add 4 127.0.0.1:7004
bin/raftkvctl member remove 4
```

## Walkthrough: kill the leader

Real output from a 3-node cluster on the machine described under
[Benchmarks](#benchmarks) (Git Bash on Windows 11).

Start the cluster and write some data:

```console
$ scripts/cluster.sh start 3
started node 1 (pid 207, log .../raftlog/.cluster/node-1.log)
started node 2 (pid 211, log .../raftlog/.cluster/node-2.log)
started node 3 (pid 215, log .../raftlog/.cluster/node-3.log)
servers: 127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003
$ bin/raftkvctl put greeting hello
OK
$ bin/raftkvctl put course 6.5840
OK
```

Stop and restart the whole cluster: everything was fsync'd to the WAL, so the
data survives and a new leader is elected in a higher term.

```console
$ scripts/cluster.sh stop && scripts/cluster.sh start 3 >/dev/null
$ scripts/cluster.sh status
ADDR            ID  ROLE      TERM  LEADER  COMMIT  APPLIED  LAST  SNAPSHOT  MATCH (leader only)
127.0.0.1:7001  1   leader    3     1       5       5        5     0         1:5 2:5 3:5
127.0.0.1:7002  2   follower  3     1       5       5        5     0
127.0.0.1:7003  3   follower  3     1       5       5        5     0
$ bin/raftkvctl get course
6.5840
```

Hard-kill the leader (`kill -9`). Within an election timeout the remaining
two servers elect a new leader in term 4, and the client fails over
transparently:

```console
$ scripts/cluster.sh kill 1
killed node 1
$ scripts/cluster.sh status
ADDR            ID  ROLE         TERM  LEADER  COMMIT  APPLIED  LAST  SNAPSHOT  MATCH (leader only)
127.0.0.1:7001  -   unreachable
127.0.0.1:7002  2   leader       4     2       6       6        6     0         1:0 2:6 3:6
127.0.0.1:7003  3   follower     4     2       6       6        6     0
$ bin/raftkvctl put after-failover yes
OK
$ bin/raftkvctl get greeting
hello
```

Restart the old leader. It recovers from its own WAL, rejoins as a follower,
and catches up on the write it missed:

```console
$ scripts/cluster.sh restart 1
started node 1 (pid 309, log .../raftlog/.cluster/node-1.log)
$ scripts/cluster.sh status
ADDR            ID  ROLE      TERM  LEADER  COMMIT  APPLIED  LAST  SNAPSHOT  MATCH (leader only)
127.0.0.1:7001  1   follower  4     2       7       7        7     0
127.0.0.1:7002  2   leader    4     2       7       7        7     0         1:7 2:7 3:7
127.0.0.1:7003  3   follower  4     2       7       7        7     0
$ curl -s "http://127.0.0.1:7001/kv/after-failover?stale=true"
{"key":"after-failover","value":"yes"}
```

The server logs (structured, via `log/slog`) show the elections:

```console
$ grep -h "leader changed" .cluster/node-3.log
... level=INFO msg="leader changed" node=3 term=3 leader=1 role=follower
... level=INFO msg="leader changed" node=3 term=4 leader=0 role=follower
... level=INFO msg="leader changed" node=3 term=4 leader=2 role=follower
```

## Architecture

```mermaid
flowchart LR
    subgraph clients[Clients]
        ctl[raftkvctl / curl]
    end
    subgraph server["raftkv server (one per machine)"]
        api["kv.Server<br/>HTTP API, redirects"]
        store["kv.Store<br/>state machine + dedup table"]
        node["raft.Node<br/>goroutine, ticker, waiters"]
        raw["raft.RawNode<br/>deterministic core<br/>(election, replication,<br/>ReadIndex, snapshots,<br/>membership)"]
        storage[("raft.FileStorage<br/>WAL + snapshot<br/>CRC32C, fsync")]
        tr["transport.HTTP<br/>per-peer queues, batching"]
    end
    peers["other raftkv servers"]

    ctl -- "PUT/GET/DELETE /kv/{key}" --> api
    api -- "Propose / ReadIndex" --> node
    api -- "Get (after ReadIndex)" --> store
    node -- "Tick / Step / Ready" --> raw
    raw -- "Save before any send" --> storage
    node -- "Apply committed entries" --> store
    node -- "Send" --> tr
    tr -- "POST /raft/messages" --> peers
    peers -- "POST /raft/messages" --> tr
    tr -- "Step" --> node
```

The core (`RawNode`) has no goroutines, timers or I/O apart from `Storage`;
time only advances through `Tick()`. `Node` adds the goroutine, ticker and
blocking API. The simulator drives `RawNode` directly, which is what makes it
deterministic. See [DESIGN.md §1](DESIGN.md#1-two-layers-a-deterministic-core-and-a-driver).

### Server roles

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> PreCandidate: election timeout\n(member of config)
    PreCandidate --> Candidate: majority pre-votes\n(term unchanged until now)
    PreCandidate --> Follower: majority reject,\nor hears leader / higher term
    Candidate --> Leader: majority votes in term T+1
    Candidate --> Candidate: election timeout\n(new pre-vote round)
    Candidate --> Follower: AppendEntries from leader\nof current term, or higher term
    Leader --> Follower: higher term seen,\nor check-quorum fails,\nor removed from config (once committed)
```

### Life of a write

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant L as Leader (kv.Server + Node)
    participant D as Leader WAL
    participant F1 as Follower 1
    participant F2 as Follower 2

    C->>L: PUT /kv/x (X-Client-Id, X-Request-Seq)
    L->>L: Propose: append entry (index i, term t)
    L->>D: Ready: write + fsync (batched with other proposals)
    par replicate
        L->>F1: MsgApp(prev, entries, commit)
        F1->>F1: consistency check, append, fsync
        F1-->>L: MsgAppResp(match = i)
    and
        L->>F2: MsgApp(prev, entries, commit)
        F2-->>L: MsgAppResp(match = i)
    end
    L->>L: majority has i and term(i) == current term: commit = i
    L->>L: apply to kv.Store (dedup by client/seq)
    L-->>C: 204 No Content
    L->>F1: next MsgApp / heartbeat carries commit = i
    F1->>F1: apply entry i
```

Reads skip the log: the leader records its commit index, confirms leadership
with one heartbeat round acknowledged by a majority, waits until it has
applied that index, then reads locally ([DESIGN.md §8](DESIGN.md#8-linearizable-reads-with-readindex-dissertation-64)).

## Safety properties and the tests that check them

The simulator checks the properties of Figure 3 of the paper **continuously**
(every `Ready` of every node in every simulated test), not just at the end.
Each row also lists tests that target the property directly.

| Property | How it is enforced | Tests |
|---|---|---|
| **Election Safety**: at most one leader per term | one vote per term, persisted before replying | sim invariant `checkLeader`; `TestOneVotePerTerm`, `TestVoteIsPersistedBeforeResponse`, `TestManyElectionsUnderPartitions`; mutant `vote-twice-per-term` |
| **Leader Append-Only** | leaders never truncate; truncating a committed entry returns `ErrSafety` | `TestLogRefusesToTruncateCommitted`, `TestLogMaybeAppendTruncatesConflicts` |
| **Log Matching** | consistency check on `(PrevLogIndex, PrevLogTerm)` | sim `CheckLogMatching` after every test; `TestRejoin`, `TestBackup` |
| **Leader Completeness** | election restriction (§5.4.1) + Figure 8 commit rule (§5.4.2) | sim invariant on every new leader; `TestFigure8Scripted`, `TestFigure8CommitRule`, `TestFigure8`, `TestFigure8Unreliable`; mutants `figure8-commit-rule`, `no-election-restriction` |
| **State Machine Safety** | follows from the above; followers commit at most `min(leaderCommit, lastNewIndex)` | sim invariant `checkApplied`; `TestCommitUsesLastNewEntry`, snapshot tests compare full KV state; mutant `commit-beyond-last-new` |
| **Linearizable KV** (reads and writes) | ReadIndex + exactly-once writes via client sessions | `TestLinearizableKV` (5 configurations, up to ~7,500 ops per run) with the checker; negative control `TestCheckerCatchesStaleReads`; mutants `readindex-no-quorum`, `no-request-dedup` |
| **Durability** across crashes | fsync before any message is released; torn-tail recovery; CRC on every record | `TestPersistCrashAll`, `TestSnapshotAllCrash`, `TestNodeFileStorageRestartWithSnapshots`, `TestLeaderCrashDataSurvives`, `TestFileStorage*` |
| **Liveness** under faults | randomized timeouts, pre-vote, check-quorum, lost-message recovery | `TestReElection`, `TestPreVotePreventsDisruption`, `TestCheckQuorumStepsDown`, `TestUnreliableAgree`, `TestMembershipChurn` |

### Mutation testing

`scripts/mutation.sh` breaks one rule at a time and runs the relevant tests.
A suite that still passes with a broken protocol is not really testing it.
Current result:

```console
$ scripts/mutation.sh
KILLED    figure8-commit-rule   (tests: ./sim -run TestFigure8Scripted)
KILLED    readindex-no-quorum   (tests: ./sim -run TestLinearizableKV)
KILLED    no-election-restriction   (tests: ./sim)
KILLED    vote-twice-per-term   (tests: ./raft ./sim)
KILLED    commit-beyond-last-new   (tests: ./raft)
KILLED    no-request-dedup   (tests: ./kv)
6/6 mutants killed
```

Two of these did not die on the first try, and fixing that improved the
tests: random crash tests almost never hit the Figure 8 interleaving once
leaders append a no-op, which is why `TestFigure8Scripted` exists; and a
ReadIndex without its quorum round went unnoticed while check-quorum was on
(it behaves like an implicit lease), which is why the linearizability matrix
includes a plain-Raft configuration and clients that sometimes contact a
random server. Details in [DESIGN.md](DESIGN.md#8-linearizable-reads-with-readindex-dissertation-64).

## Testing

```sh
go test ./...                              # everything (about 15s)
RAFTLOG_SEEDS=200 go test ./sim/           # each randomized sim test with 200 seeds
go test ./sim/ -run TestFigure8 -v         # one family
go test -race ./...                        # race detector (needs cgo; runs in CI on Linux)
scripts/mutation.sh                        # mutation testing
make lint                                  # gofmt, go vet, staticcheck
```

The test suite has four layers:

1. **Unit tests** (`raft/*_test.go`): the in-memory log, both storage
   implementations against one conformance suite, torn-write and corruption
   recovery, and white-box protocol tests on a hand-driven network of
   `RawNode`s (vote persistence, conflict hints, the Figure 8 rule,
   ReadIndex).
2. **Simulation tests** (`sim/*_test.go`): ports of the 6.5840 Lab 3A-3D
   tests (initial election, re-election, many elections, basic/fail
   agreement, rejoin, backup, persistence, Figure 8, unreliable agreement,
   snapshots) plus membership changes, pre-vote, check-quorum, fast
   backtracking, linearizability under chaos, and determinism. Each
   randomized test runs with seeds 1-5 by default; `RAFTLOG_SEEDS=N` runs N.
3. **Real-goroutine tests** (`raft/node_test.go`): three `Node`s connected
   by channels, with failover, restart from `FileStorage`, snapshots,
   membership, and shutdown with in-flight requests. `goleak` verifies no
   goroutine is leaked.
4. **End-to-end tests** (`kv/cluster_test.go`, `transport/http_test.go`):
   real servers on loopback sockets through the HTTP transport and the KV
   client, including leader crash and restart on the same address, redirects,
   duplicate-request suppression, and adding/removing a server over HTTP.

Flakiness: the full suite passed 5 consecutive runs of
`go test -count=1 ./...`; three consecutive runs of
`go test -count=8 -cpu 1,2,16 ./raft ./kv ./transport ./sim` (all packages in
parallel, to add CPU contention) passed; and the simulator passed with
`RAFTLOG_SEEDS=300`. One earlier stress failure under contention was traced to
tests assuming leadership could not move mid-test; those tests now retry on
the current leader, as a real client would. Simulator tests cannot be flaky by
construction (same seed, same execution).

**Race detector:** `go test -race` requires cgo, and the development machine
(Windows, no C toolchain) could not run it, so it has **not** been run
locally. CI runs `go test -race ./...` on Linux on every push. The code was
written to keep all `RawNode` state on one goroutine, with everything shared
behind mutexes or atomics.

## Benchmarks

All numbers below are real measurements from `go test -bench . -benchtime 3s -count 3`
(reported as the median of the three runs; ranges where runs differed a lot).

**Hardware:** AMD Ryzen 7 5800HS (8 cores / 16 threads), 16 GB RAM, Micron
2450 512 GB NVMe SSD, Windows 11, Go 1.27.4. Absolute numbers will differ on
other machines, and fsync cost in particular varies a lot between disks and
operating systems.

### Real `raft.Node` (3 nodes in one process, channel transport)

These measure the implementation itself: no network, but real goroutines,
real batching and, for `file+fsync`, a real `fsync` per `Ready` on every node.
A commit means: proposed on the leader, replicated to a majority, applied to
the leader's state machine, result returned to the caller.

| Benchmark | Storage | Time per op | Throughput |
|---|---|---|---|
| Commit, one proposer at a time (latency) | memory | 10.4 µs | ~96k ops/s |
| Commit, 256 concurrent proposers | memory | 1.51 µs | ~660k ops/s |
| Commit, one proposer at a time (latency) | file + fsync | 6.71 ms | ~150 ops/s |
| Commit, 256 concurrent proposers | file + fsync | 103 µs (one run: 228 µs) | ~9.7k ops/s |
| ReadIndex (heartbeat round, no log write) | memory | 6.9 µs | ~145k ops/s |
| `FileStorage.Save`, 1 entry + fsync | file | 2.36 ms | |
| `FileStorage.Save`, 64 entries + fsync | file | 2.22 ms | |

The fsync rows show why group commit matters: one `Save` costs about the
same for 1 or 64 entries, so batching all proposals that arrive while the
previous fsync is in flight raises durable throughput by roughly 65x over
one-at-a-time commits. Sequential latency (6.7 ms) is dominated by two
fsyncs in series: the leader persists the entry before sending it, then a
follower persists it before acknowledging.

### Simulated network (`package sim`)

Wall time is the CPU cost of simulating every node on one goroutine; the
`virt` metrics are in virtual time with 1-5 ms one-way latency (so about
6 ms per round trip on average) and depend only on the protocol.

| Benchmark | Nodes | Wall time per commit | Virtual result |
|---|---|---|---|
| Commit latency (sequential) | 3 | 5.8 µs | 5.13 ms per commit |
| Commit latency (sequential) | 5 | 10.9 µs | 5.54 ms per commit |
| Throughput (1,000 proposals offered per virtual ms) | 3 | 5.4 µs | ~232k commits per virtual second |
| Throughput (1,000 proposals offered per virtual ms) | 5 | 10.8 µs | ~225k commits per virtual second |

Commit latency is one round trip to the fastest majority, as expected (with
5 nodes the leader waits for the 2nd-fastest of 4 followers instead of the
faster of 2). Under saturation the leader is limited by its flow-control
window (`MaxEntriesPerMsg` = 256 entries, `MaxInflightMsgs` = 16) relative to
the round-trip time, not by CPU.

Reproduce with `make bench` or
`go test -run '^$' -bench . -benchtime 3s ./raft/ ./sim/`.

## What is not implemented

Being explicit about scope:

- **Joint consensus** (paper §6). Only single-server membership changes, so
  changing several servers takes several steps. There is no **learner /
  catch-up** phase: a new server votes immediately, which can reduce
  availability while it catches up.
- **Leadership transfer** (dissertation §3.10) and **leader leases**. Reads
  always pay one heartbeat round (ReadIndex); there is no lease-based read
  path.
- **Snapshot streaming / chunking.** A snapshot is sent as one message and
  kept in memory, and the state machine is serialized synchronously on the
  Raft goroutine. Fine for this KV store, not for multi-GB state.
- **Client session expiry.** The deduplication table grows with the number
  of distinct client IDs and is never garbage-collected.
- **Flow control by bytes.** Pipelining is bounded by message and entry
  counts (`MaxEntriesPerMsg`, `MaxInflightMsgs`), not by bytes in flight.
- **Transport security.** The HTTP transport has no TLS or authentication;
  run it only on a trusted network.
- **gRPC.** The transport is HTTP/JSON over `net/http`. This keeps the
  module free of a protobuf toolchain and makes the wire format inspectable
  with curl; `raft.Transport` is a two-method interface, so a gRPC transport
  would be a drop-in addition.
- **Disk-full and fsync-failure handling.** A storage error stops the node
  (fail-stop) rather than being retried.
- **Race detector run locally** (see [Testing](#testing)).

## Project layout

```
raft/                  the consensus library
  rawnode.go           RawNode: state, Step/Tick/Ready, persistence ordering
  election.go          elections, pre-vote, check-quorum, leader stickiness
  replication.go       AppendEntries, flow control, backtracking, commit rule
  readindex.go         linearizable reads
  snapshot.go          compaction and InstallSnapshot
  membership.go        single-server configuration changes
  progress.go          per-follower replication state (probe/replicate/snapshot)
  log.go               in-memory log with snapshot offset
  storage.go           Storage interface, MemoryStorage, Bootstrap
  filestorage.go       WAL + snapshot files with CRC32C and fsync
  node.go              goroutine driver with blocking API
  transport.go         Transport and StateMachine interfaces
  types.go errors.go config.go doc.go
kv/                    replicated KV: state machine, HTTP server, client
transport/             HTTP/JSON raft.Transport
sim/                   deterministic simulator, invariants, KV workload, tests
lincheck/              linearizability checker (WGL + memoization)
cmd/raftkv/            server binary
cmd/raftkvctl/         CLI client
scripts/               cluster.sh, cluster.ps1, mutation.sh
DESIGN.md              implementation notes
```

## References

- Diego Ongaro and John Ousterhout. [In Search of an Understandable Consensus Algorithm (Extended Version)](https://raft.github.io/raft.pdf). USENIX ATC 2014.
- Diego Ongaro. [Consensus: Bridging Theory and Practice](https://github.com/ongardie/dissertation). PhD dissertation, Stanford, 2014 (pre-vote §9.6, single-server membership §4, ReadIndex §6.4).
- Diego Ongaro. [Bug in single-server membership changes](https://groups.google.com/g/raft-dev/c/t4xj6dJTP6E). raft-dev mailing list, 2015.
- MIT [6.5840 (formerly 6.824) Distributed Systems](https://pdos.csail.mit.edu/6.824/), Lab 3 (Raft) and Lab 4 (fault-tolerant KV); the simulator tests are modelled on its test suite.
- Gavin Lowe. Testing for linearizability. *Concurrency and Computation: Practice and Experience*, 2017; Jeannette Wing and Chun Gong, Testing and verifying concurrent objects, 1993.
- Anish Athalye. [Porcupine](https://github.com/anishathalye/porcupine), a fast linearizability checker (design inspiration for `lincheck`).
- [etcd/raft](https://github.com/etcd-io/raft): the RawNode/Ready split and progress-state flow control follow its design.

## License

MIT. See [LICENSE](LICENSE). Written by Joshua Kumar ([@Josh2106](https://github.com/Josh2106)).
