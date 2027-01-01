# Accord

Accord is a Go implementation of the Raft consensus algorithm described in [*In Search of an Understandable Consensus Algorithm*](https://raft.github.io/raft.pdf) (Ongaro and Ousterhout, 2014). It provides the core consensus pieces as a small library: leader election, replicated log, majority-based commitment, and ordered application of committed commands to a pluggable state machine.

The project is educational in intent (implementing Raft directly from the paper's rules) and engineering-oriented in structure: the consensus core is separated from transport, RPC wiring, and the application state machine so the same node logic can be exercised by tests, a local gRPC cluster harness, or an embedding application.

## Features

Implemented and exercised by the current codebase:

- Node roles and transitions (`follower`, `candidate`, `leader`) with term-based stepping down.
- Randomized election timeouts (150–300ms) and fixed heartbeat interval (50ms) (`config.go`).
- Leader election and re-election via `RequestVote` RPCs, majority vote counting, and stale-reply checks.
- Heartbeats and log replication over the same `AppendEntries` RPC (empty entries = heartbeat).
- Log consistency checks (`prevLogIndex`/`prevLogTerm`), conflict detection, suffix truncation, and follower repair.
- Leader-side replication tracking (`nextIndex`/`matchIndex`) with backtracking on `AppendEntries` rejection.
- Majority-based commitment, including the Raft rule that only entries from the leader's current term are committed by counting replicas.
- Commit index propagation to followers and ordered in-memory application to a `StateMachine`.
- gRPC transport (`proto/accord.proto`, `transport/`) and a local multi-node cluster harness (`internal/cluster/`).
- Interactive demo CLI for manual inspection (`cmd/demo/`).

Not implemented: persistence/crash recovery, log compaction/snapshots, `InstallSnapshot`, dynamic membership, client RPC/redirect/deduplication, or linearizable reads.

## Architecture

Accord keeps consensus decisions in `package accord` and pushes I/O and application semantics to the edges:

- **Consensus core (`node.go`, `log.go`, `replication.go`, `statemachine.go`)** owns Raft state, elections, RPC handlers, replication, commitment, and apply. It depends on protobuf message types for RPC payloads but does not own sockets or application logic.
- **Transport (`transport/`)** adapts gRPC to the node. `transport.Server` registers a gRPC `Accord` service and forwards RPCs to `Node.HandleRequestVote` / `Node.HandleAppendEntries`. `transport.GRPClient` dials a peer and returns an `accordproto.AccordClient`.
- **Application state machine (`StateMachine`)** is an interface implemented by the embedding application. Accord delivers committed command bytes in log order; it does not interpret command contents.
- **Cluster harness (`internal/cluster/`)** is test/demo wiring: it creates nodes, starts gRPC servers, connects peers, and manages lifecycle. It is intentionally `internal`.
- **Demo (`cmd/demo/`)** is a small REPL over the cluster harness for observing elections, replication, and failure scenarios.

```mermaid
flowchart LR
    App[Application / demo] -->|Propose command| Node
    Node -->|Apply committed command| SM[StateMachine]

    subgraph Accord core
        Node[Node\nnode.go / log.go / replication.go]
        Log[(In-memory log)]
        Node --- Log
    end

    Node <-->|RequestVote / AppendEntries handlers| Server[transport.Server\ngRPC server]
    Node -->|AppendEntries / RequestVote calls| Client[accordproto.AccordClient]
    Client <-->|gRPC| PeerServer[peer transport.Server]
    Server <-->|gRPC| PeerClient[peer client]
```

| Component | Responsibility | Code |
|---|---|---|
| `Node` | Raft state machine: roles, terms, timers, elections, RPC handlers, replication, commitment, apply | [`node.go`](node.go), [`replication.go`](replication.go), [`log.go`](log.go) |
| `StateMachine` | Application callback for committed commands (`Apply([]byte)`) | [`statemachine.go`](statemachine.go) |
| `Dummy` | Test/demo state machine that records applied command bytes | [`internal/statemachine/dummy.go`](internal/statemachine/dummy.go) |
| gRPC service/proto | RPC schema for `RequestVote` and `AppendEntries` | [`proto/accord.proto`](proto/accord.proto) |
| `transport.Server` | gRPC server that forwards RPCs to a `Node` | [`transport/grpc_server.go`](transport/grpc_server.go) |
| `transport.GRPClient` | gRPC client connection to a peer | [`transport/grpc_client.go`](transport/grpc_client.go) |
| `cluster.Cluster` | Local multi-node wiring/lifecycle for tests and demo | [`internal/cluster/cluster.go`](internal/cluster/cluster.go) |
| `cmd/demo` | Interactive CLI for observing cluster behavior | [`cmd/demo/main.go`](cmd/demo/main.go) |

## How It Works

### 4.1 Leader Election

Every node starts as a follower with term `0` and a dummy log entry at index `0`. The timer loop (`timerLoop`) runs a single `time.Timer`; for followers/candidates it uses a randomized election timeout (`randomElectionTimeout`, 150–300ms), for leaders it uses the heartbeat interval.

When a follower/candidate times out, `startElection` transitions to `candidate`, increments `currentTerm`, votes for itself, snapshots the last log index/term, resets the election timer, and sends `RequestVote` RPCs to peers in parallel goroutines. Vote replies are counted under `n.mu`; stale replies (wrong term/role) are ignored. A higher term in any reply causes `stepDown()`.

`HandleRequestVote` rejects stale terms, steps down on a higher term, and grants a vote only when the candidate is not already voted for another candidate in the same term and the candidate's log is at least as up-to-date (`isUpToDate`, comparing last log term, then last log index).

When a candidate observes a majority, `becomeLeader` (re-checking role under lock) initializes `nextIndex`/`matchIndex` and starts one long-lived `appendSender` goroutine per peer. Each sender immediately calls `replicateTo`, establishing leadership with an AppendEntries RPC.

```mermaid
sequenceDiagram
    participant A as Node A (follower)
    participant B as Node B (follower)
    participant C as Node C (follower)

    Note over A,C: All nodes wait for a randomized election timeout
    A->>A: timeout -> candidate, term++, vote self
    par RequestVote RPCs
        A->>B: RequestVote(term, lastLogIndex, lastLogTerm)
    and
        A->>C: RequestVote(term, lastLogIndex, lastLogTerm)
    end
    B-->>A: VoteGranted=true (term)
    C-->>A: VoteGranted=true (term)
    Note over A: votes >= majority -> leader
    par Initial AppendEntries heartbeat
        A->>B: AppendEntries(term, prevLogIndex/Term, entries=[], leaderCommit)
    and
        A->>C: AppendEntries(term, prevLogIndex/Term, entries=[], leaderCommit)
    end
    B-->>A: Success=true
    C-->>A: Success=true
```

### 4.2 Log Replication and Commitment

`Propose(command)` is the local submission path. It accepts only on the current leader: it appends the command to the leader's local log (`appendLocal`, cloning command bytes) and returns `(index, term, ok)`. Acceptance means "appended to the leader's log", not "committed".

Each leader peer has an `appendSender` goroutine that ticks every `heartbeatInterval` and calls `replicateTo(peer)`. `replicateTo` builds an `AppendEntriesRequest` from `nextIndex[peer]` (`prevLogIndex/Term`, entries from `nextIndex` onward, `leaderCommit`), releases `n.mu` before the RPC, then processes the reply under lock. A successful reply advances `matchIndex`/`nextIndex` for that peer and may advance `commitIndex`. A failed consistency check decrements `nextIndex` (floor 1) so a later RPC probes an earlier prefix. A higher reply term steps the leader down.

On followers, `HandleAppendEntries` performs term checks, steps down on a higher term (or when a candidate sees a current-term leader), resets the election timer for any current-term AppendEntries, verifies `prevLogIndex`/`prevLogTerm`, resolves conflicts by truncating a conflicting suffix and appending new entries, then advances `commitIndex` up to `min(leaderCommit, lastLogIndex)` and applies committed entries.

```mermaid
sequenceDiagram
    participant App as Application
    participant L as Leader
    participant F1 as Follower 1
    participant F2 as Follower 2

    App->>L: Propose(cmd)
    L->>L: append to local log (accepted, uncommitted)
    L-->>App: (index, term, ok)

    par appendSender replication
        L->>F1: AppendEntries(prevLogIndex/Term, entries=[cmd], leaderCommit)
    and
        L->>F2: AppendEntries(prevLogIndex/Term, entries=[cmd], leaderCommit)
    end
    F1->>F1: consistency check, append, update commitIndex
    F2->>F2: consistency check, append, update commitIndex
    F1-->>L: Success=true
    F2-->>L: Success=true

    Note over L: majority replicated current-term entry -> commitIndex advances
    L->>L: applyCommitted() -> StateMachine.Apply(cmd)

    Note over L,F2: next AppendEntries carries updated leaderCommit
    L->>F1: AppendEntries(leaderCommit advanced)
    L->>F2: AppendEntries(leaderCommit advanced)
    F1->>F1: apply committed entries
    F2->>F2: apply committed entries
```

### 4.3 Log Consistency and Recovery from Divergence

The leader treats each follower as having its own replication point:

- `nextIndex[peer]` is the next log index to send to that peer (initialized to `lastLogIndex + 1` on leadership).
- `matchIndex[peer]` is the highest index known replicated on that peer.
- Every `AppendEntries` includes `prevLogIndex` and `prevLogTerm`, the identity of the entry immediately before the new entries.

A follower accepts entries only when its log contains an entry at `prevLogIndex` with term `prevLogTerm` (`matchPrevLog`). On mismatch it returns `Success=false` and leaves its log unchanged. The leader then decrements `nextIndex[peer]` and retries on the next sender tick until the prefix matches. When it matches, follower-side `appendEntriesFrom` keeps already-matching entries, truncates only on a real term conflict at the same index, then appends missing entries.

Example (leader term 3, leader has committed/applied through index 4 in this scenario):

| Index | 0 | 1 | 2 | 3 | 4 |
|---|---:|---:|---:|---:|---:|
| Leader | (0,0) | (1,a) | (1,b) | (2,c) | (3,d) |
| Follower before | (0,0) | (1,a) | (1,b) | (2,c) | (2,old-x) |
| Follower after repair | (0,0) | (1,a) | (1,b) | (2,c) | (3,d) |

Repair sequence: leader first probes `prevLogIndex=4` (too far for a conflicting term at 4) and gets `Success=false`; it backs `nextIndex` down until `prevLogIndex=3, prevLogTerm=2` matches. The follower detects the conflict at index 4 (term 2 != term 3), truncates index 4 onward, appends `(3,d)`, and later advances `commitIndex` from `leaderCommit`.

## Implementation Decisions

- **Single mutex per node (`Node.mu`)**: all Raft state is guarded by one mutex. This keeps correctness reasoning local (no lock ordering between node subsystems) at the cost of coarse-grained contention; RPC I/O is performed outside the lock.
- **One timer, owned by `timerLoop`**: a single `time.Timer` is reset through a buffered `resetTimer` channel. This avoids multiple racing timers per role and centralizes role-dependent timeout selection (`heartbeatInterval` vs randomized election timeout).
- **Parallel RequestVote dispatch, serial per-peer AppendEntries**: elections start one goroutine per peer (`startElection`) because votes are independent and latency matters. Replication uses one long-lived `appendSender` goroutine per peer, so each peer has at most one in-flight AppendEntries path per leadership term.
- **Stale-reply revalidation**: after an RPC returns, the node re-checks term/role under `n.mu` before mutating leader/follower state. This prevents delayed responses from an old term from advancing `nextIndex`/`matchIndex` or causing invalid transitions.
- **Lock released before network calls**: both vote and AppendEntries RPCs copy/snapshot needed state, unlock, perform network I/O with a context timeout (`time.Second`), then relock for reply handling.
- **Replication payloads are copied**: `entriesForReplication` clones command bytes into fresh protobuf entries before unlock so marshaling cannot race with local log mutations.
- **Per-term heartbeat sender cancellation**: `becomeLeader` closes the previous `senderStop` channel and installs a new one, so old leadership goroutines exit promptly on step-down/re-election; `Stop()` also closes it.
- **State machine abstraction**: `StateMachine.Apply([]byte)` receives opaque committed bytes. Apply is synchronous and runs while `Node.mu` is held (`applyCommitted`), so implementations must be fast and must not call back into `Node`.
- **Dummy log index 0**: `NewNode` seeds `log[0]` with a zero-term dummy entry. This keeps Raft's 1-based log indexing aligned with slice positions and makes `prevLogIndex == 0` a natural base case.
- **gRPC as transport, protobuf as RPC schema**: transport is split into `transport.Server`/`GRPClient`; consensus logic calls `HandleRequestVote`/`HandleAppendEntries` and peer clients. The transport is replaceable in principle, but the current node API still accepts `accordproto.AccordClient` directly.

## Getting Started

### Prerequisites

- Go `1.27.3` (from [`go.mod`](go.mod))
- `protoc` and Go protobuf/grpc plugins only if you need to regenerate [`proto/`](proto/) files

### Build

```bash
git clone https://github.com/yadneshx17/accord.git
cd accord
go mod download
go build ./...
```

### Run the simple runner

`cmd/main.go` starts a 6-node local cluster and blocks until interrupted:

```bash
go run ./cmd
```

### Regenerate protobufs (only when `proto/accord.proto` changes)

Generated files (`proto/accord.pb.go`, `proto/accord_grpc.pb.go`) are already checked in. Regenerate only if needed:

```bash
protoc --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  proto/accord.proto
```

## Interactive Demo

The demo starts a 5-node local cluster (gRPC over loopback, in one process) and exposes a small REPL:

```bash
go run ./cmd/demo
```

| Command | Usage | Description |
|---|---|---|
| `status` | `status` | Show node role, term, last log index, commit index, last applied |
| `propose` | `propose <command>` | Submit a command to the current leader; reports acceptance and observed commit |
| `logs` | `logs <nodeID>` | Show log entries (excluding dummy index 0) and commit status |
| `state` | `state <nodeID>` | Show commands applied by the node's dummy state machine |
| `stop` | `stop <nodeID>` | Stop a node and its RPC server (no restart) |
| `help` | `help` | List commands |
| `exit` | `exit` | Gracefully stop the cluster |

Example session:

```text
Accord demo cluster started (5 nodes, local gRPC).
Type 'help' for commands. Waiting for leader election...

accord> status
NODE     ROLE      TERM  LAST_LOG  COMMIT  APPLIED
node-01  leader    1     0         0       0
node-02  follower  1     0         0       0
node-03  follower  1     0         0       0
node-04  follower  1     0         0       0
node-05  follower  1     0         0       0
accord> propose hello world
accepted by node-01 (term=1 index=1)
committed (leader commitIndex=1)
accord> propose second command
accepted by node-01 (term=1 index=2)
committed (leader commitIndex=2)
accord> logs node-01
node=node-01 role=leader term=1 commitIndex=2 (running)
INDEX  TERM  COMMAND         COMMITTED
1      1     hello world     true
2      1     second command  true
accord> state node-01
1       hello world
2       second command
accord> stop node-01
node-01 stopped (node process + RPC server). It will not restart (no persistence/recovery).
accord> status
NODE     ROLE      TERM  LAST_LOG  COMMIT  APPLIED
node-01  stopped   1     2         2       2
node-02  leader    2     2         2       2
node-03  follower  2     2         2       2
node-04  follower  2     2         2       2
node-05  follower  2     2         2       2
```

Suggested walkthrough:

1. Start the demo and run `status` until one node is `leader`.
2. Run `propose` a few times; observe acceptance then commitment.
3. Inspect `logs <nodeID>` and `state <nodeID>` on different nodes.
4. `stop` the leader, wait briefly, run `status` to observe re-election.
5. Propose again through the new leader.
6. Stop enough nodes to remove quorum (for 5 nodes, stop 3 total). A remaining leader cannot commit new entries because majority replication is unavailable; remaining followers cannot elect a new leader because a majority vote is unavailable.

The demo does not implement `isolate`/`heal`: a clean heal would require restartable/fixed-address transport wiring.

## Library Usage

The public consensus surface is `accord.NewNode`, `Node.Start/Stop`, `Node.Propose`, RPC handlers, and the `StateMachine` interface. Transport wiring is manual (the same pattern used by `internal/cluster/cluster.go`, but without importing `internal` packages).

```go
package main

import (
	"fmt"
	"time"

	"github.com/yadneshx17/accord"
	accordproto "github.com/yadneshx17/accord/proto"
	"github.com/yadneshx17/accord/transport"
)

type KV struct{}

func (k *KV) Apply(command []byte) {
	// Apply must be fast and must not call back into Node.
	fmt.Println("applied:", string(command))
}

func main() {
	ids := []accord.CandidateID{"node-1", "node-2", "node-3"}
	nodes := map[accord.CandidateID]*accord.Node{}
	servers := map[accord.CandidateID]*transport.Server{}
	clients := map[accord.CandidateID]*transport.GRPClient{}

	// 1. Create nodes and start gRPC servers.
	for _, id := range ids {
		peers := make([]accord.CandidateID, 0, len(ids)-1)
		for _, p := range ids {
			if p != id {
				peers = append(peers, p)
			}
		}
		n := accord.NewNode(id, peers, &KV{})
		srv := transport.NewServer(n)
		if _, err := srv.Start(); err != nil {
			panic(err)
		}
		nodes[id] = n
		servers[id] = srv
	}

	// 2. Dial peers and inject per-peer clients.
	for _, id := range ids {
		c, err := transport.NewGRPClient(servers[id].Addr())
		if err != nil {
			panic(err)
		}
		clients[id] = c
	}
	for id, n := range nodes {
		for peer, c := range clients {
			if peer != id {
				n.SetClient(peer, c.Connect())
			}
		}
	}

	// 3. Start Raft timers/replication loops.
	for _, n := range nodes {
		n.Start()
	}
	defer func() {
		for _, n := range nodes {
			n.Stop()
		}
		for _, s := range servers {
			s.Stop()
		}
		for _, c := range clients {
			_ = c.Close()
		}
	}()

	// 4. Submit a command to whichever node is currently leader.
	time.Sleep(500 * time.Millisecond)
	for _, n := range nodes {
		if _, isLeader := n.LeaderTerm(); isLeader {
			index, term, ok := n.Propose([]byte("set x=1"))
			fmt.Println("proposed:", index, term, ok)
			break
		}
	}

	time.Sleep(500 * time.Millisecond)
}
```

Notes:
- `Propose` returns acceptance (`ok`) and the log `index`/`term`; it does not wait for commit.
- There is no client-facing leader redirect API; callers must submit to the current leader.
- Command bytes are opaque to Accord.

## Safety Properties

The table below maps Raft's Figure 3 properties to the current implementation. "Intended" means the code structure follows the rule; "tested" means there is an automated test that directly exercises that aspect.

| Property | Raft meaning | Accord implementation | Status |
|---|---|---|---|
| Election Safety | At most one leader per term | Candidates vote for self once per term (`votedFor`); `HandleRequestVote` grants only if not already voted for another candidate; leaders only emerge after majority in `startElection`/`becomeLeader` | Intended; election-safety violation is checked by cluster tests (`startSafetyWatcher`) |
| Leader Append-Only | Leader never overwrites/deletes log entries; it only appends | Leader appends via `appendLocal` in `Propose`; no leader-side truncation path exists | Intended; no dedicated property test |
| Log Matching | Same index+term implies same command and identical prefix | Followers accept only matching `prevLogIndex/prevLogTerm`; conflicts truncate suffix and append leader entries (`appendEntriesFrom`) | Intended; divergence repair covered by replication tests |
| Leader Completeness | A committed entry will be present in future leaders | Election restriction (`isUpToDate`) rejects candidates with less up-to-date logs; commitment uses current-term majority rule | Intended, but incomplete without durable persistence across crashes/restarts |
| State Machine Safety | Different state machines never apply different commands at same index | Committed entries are applied in index order once (`applyCommitted`, `lastApplied < commitIndex`); commands come from committed log prefix | Intended; ordered apply/convergence covered by tests, no byzantine/fault-injection proof |

## Testing

Run all tests:

```bash
go test ./...
```

Run with the race detector:

```bash
go test -race ./...
```

Run package-focused tests:

```bash
go test -race ./internal/cluster/...
go test -race -run TestHandleAppendEntries ./...
```

Current automated coverage includes:

- `TestElectionAndHeartbeatStability` — a leader is elected and remains stable without failures.
- `TestReElectionAfterLeaderStops` — stopping the leader leads to a new leader.
- `TestNoLeaderWithoutMajority` — no leader can be elected/maintained without quorum.
- `TestHandleAppendEntriesLogRepairAndCommit` — AppendEntries consistency checks, conflict truncation, and commit application behavior.
- `TestRequestVoteLogUpToDateCheck` — vote rejection for less up-to-date candidate logs.
- `TestCommitOnlyCurrentTermByCounting` — current-term-only majority commit rule.
- `TestLeaderReplicationRepairsDivergentLogs` — nextIndex backtracking and follower convergence.
- `TestReplicateToReplyGuards` — stale/higher-term replication reply handling.
- `TestClusterLogReplicationAndApply` — end-to-end replication and ordered apply across a live gRPC cluster.
- `TestClusterCommitsWithMajorityDespiteTwoDown` / `TestClusterCannotCommitWithoutMajority` — commit behavior with and without majority.

The tests use in-memory nodes and local gRPC loopback. There is no fault-injection framework, no disk-crash recovery test, and no formal verification.

## Limitations

- **In-memory only**: term, vote, log, and state machine state are not persisted. A restarted process starts fresh.
- **Crash-stop model**: nodes can be stopped, but not restarted with recovered state.
- **No log compaction**: the log grows without snapshots; there is no `InstallSnapshot` RPC.
- **Static membership**: peers are fixed at node construction; there is no joint consensus/config change.
- **No client protocol**: there is no client RPC, leader redirection, request deduplication, retry policy, or linearizable read path.
- **Apply contract is strict**: `StateMachine.Apply` runs while `Node.mu` is held and must not call back into `Node`.
- **No production hardening**: no authentication/TLS configuration, no observability metrics, no backpressure policy, and no explicit production-readiness claim.
- **Library API is minimal**: embedding requires manual transport wiring (`SetClient` with peer clients, server forwarding to handlers).

## Future Work

- [ ] Persistent storage and crash recovery
- [ ] Log compaction and snapshotting
- [ ] InstallSnapshot RPC
- [ ] Dynamic cluster membership using joint consensus
- [ ] Linearizable reads
- [ ] Client request deduplication
- [ ] Client-side leader discovery, redirection and retries

## References

- Diego Ongaro and John Ousterhout, [*In Search of an Understandable Consensus Algorithm (Extended Version)*](https://raft.github.io/raft.pdf), 2014.
- [The Raft Consensus Algorithm](https://raft.github.io/) (paper, visualization, and related material).
- Paper sections most relevant to this implementation: §5.1 (basics), §5.2 (leader election), §5.3 (log replication), §5.4 (safety), §5.4.2 (commitment restriction), Figure 2 (RPC rules), Figure 3 (safety properties).
