# raftkv: a distributed key-value store with Raft, written from scratch

Three or more nodes elect a leader, replicate a log, and **keep working when a node dies**.
Pure Go, standard library only: no Docker, no database, no dependencies. About 6,000 lines including tests.

The point of the project is Raft itself, the consensus algorithm behind etcd, Consul and CockroachDB.
Everything is implemented here rather than imported: leader election, log replication, a crash-safe
write-ahead log, snapshots, and linearizable reads.

## Try it in 30 seconds: break a cluster by hand

```powershell
go run ./cmd/raftdemo
```

A 3-node cluster starts inside one process (data on real disk). Type commands and watch Raft react:

```
raft> put city Kisumu
  ✓ city = "Kisumu"   (committed through leader node 2)
raft> kill leader
  ☠ node 2 crashed
      · node 3: starting election term=2
      · node 3: became leader term=2
raft> get city
  ✓ city = "Kisumu"   (linearizable read via leader node 3)     <- nothing lost
raft> start 2                      <- the crashed node recovers from its disk and catches up
raft> partition 1 | 2,3            <- split the network: the lone node cannot make progress,
raft> put x 1                         the majority side keeps working
raft> sget 1 x                     <- a STALE read from the cut-off node: it does not have x
raft> heal
```

`help` lists everything: `kill`, `start`, `isolate`, `partition 1,2 | 3,4,5`, `cut`, `drop 0.2` (lose 20% of
messages), `status`, `put/get/del/incr/cas`. Use `-n 5` for five nodes.
The cut-off node stays at its old term instead of inflating it: that is **Pre-Vote** at work.

## Run a real cluster (3 separate processes)

Open three PowerShell windows in the project folder. Generate a strong shared secret once, then set the
same value in all three node windows. The secret must contain at least 32 bytes:

```powershell
$peers = "1=127.0.0.1:8001,2=127.0.0.1:8002,3=127.0.0.1:8003"
$bytes = [byte[]]::new(32)
[System.Security.Cryptography.RandomNumberGenerator]::Fill($bytes)
$env:KV_CLUSTER_SECRET = [Convert]::ToHexString($bytes).ToLowerInvariant()
$clientBytes = [byte[]]::new(32)
[System.Security.Cryptography.RandomNumberGenerator]::Fill($clientBytes)
$env:KV_CLIENT_TOKEN = [Convert]::ToHexString($clientBytes).ToLowerInvariant()

go run ./cmd/kvd -id 1 -peers $peers        # window 1
go run ./cmd/kvd -id 2 -peers $peers        # window 2
go run ./cmd/kvd -id 3 -peers $peers        # window 3
```

The node refuses to start if either secret is missing or shorter than 32 bytes. Set the same client token on every node and on trusted client machines. Keep both secrets out of source control
and do not paste it into issue reports. Prefer the environment variable over the `-secret` flag, because
command-line arguments may be visible to other local processes.

Talk to it from a fourth window:

```powershell
go run ./cmd/kvctl put name alice
go run ./cmd/kvctl get name
go run ./cmd/kvctl incr visits          # atomic counter
go run ./cmd/kvctl cas name alice bob   # compare-and-swap
go run ./cmd/kvctl status               # role / term / log position of every node
```

Now **press Ctrl+C in the leader's window** (or kill its process) and run `kvctl status` and `kvctl get name`
again: a new leader is elected within about half a second and no data is lost. Start the node again with the same
command and it catches up by itself. Data lives in `data/node<id>/`.

### HTTP API

| Request | Meaning |
|---|---|
| `PUT /kv/{key}` (body = value) | write, `204` |
| `GET /kv/{key}` | linearizable read, `200` value or `404`. Add `?stale=1` to read this node's local state |
| `DELETE /kv/{key}` | `{"existed": bool}` |
| `POST /cas/{key}` `{"expect":"old"\|null,"value":"new"}` | compare-and-swap (`null` = only if absent) |
| `POST /incr/{key}?delta=N` | atomic counter |
| `GET /status` | this node's view of the cluster |

A node that is not the leader replies `307` redirecting to the leader (with an `X-Raft-Leader` header).
Writes may carry `X-Client-Id` + `X-Seq`: a request resent with the same pair is applied **exactly once**.

### From Go

```go
c := client.NewWithToken(os.Getenv("KV_CLIENT_TOKEN"), "127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003")
err := c.Put(ctx, "name", "alice")           // finds the leader, rides out elections, exactly-once
v, err := c.Get(ctx, "name")                 // linearizable
n, err := c.Incr(ctx, "visits", 1)
```

## How a write travels

```
client ──PUT──► any node ──307──► leader
                                    │ 1. append to its log + fsync the write-ahead log
                                    │ 2. send AppendEntries to followers (each fsyncs before replying)
                                    │ 3. once a MAJORITY has it: the entry is COMMITTED
                                    │ 4. apply to the key-value state machine, answer the client
                                    ▼
                        followers learn the new commit index from the next heartbeat
```

With 3 nodes a majority is 2, so one node may fail; with 5 nodes, two. If a majority is unreachable, writes
**stop** instead of risking inconsistent data. That is the CAP trade-off Raft makes (consistency over availability).

## What is implemented (and where)

| Raft feature | Notes | Code |
|---|---|---|
| Leader election | randomised timeouts, one vote per term, votes fsynced before they are sent | `internal/raft/node.go` |
| **Pre-Vote** | a node that lost contact cannot inflate its term and disrupt a healthy cluster when it returns | `startPreVote`, `handleVote` |
| **CheckQuorum + leader stickiness** | a leader cut off from the majority steps down; nodes with a live leader ignore disruptive candidates | `onHeartbeat`, `hasActiveLeader` |
| Log replication | one-in-flight pipeline per follower, batching, **fast conflict backtracking** (skips a whole term per round trip) | `sendAppend`, `handleAppendEntries` |
| Commit rule | a leader only counts replicas for entries of its own term (paper figure 8) and appends a no-op on election | `advanceCommit`, `becomeLeader` |
| **Durable write-ahead log** | CRC32 per record, fsync before acknowledging, torn-tail repair, mid-file corruption is reported, never skipped | `internal/raft/wal.go` |
| **Snapshots** | log compaction, crash-safe snapshot + log rewrite, `InstallSnapshot` for followers that fell too far behind | `handleCompact`, `handleInstallSnapshot` |
| **Linearizable reads** | ReadIndex: the leader confirms with a heartbeat round that it is *still* leader before answering. Reads never enter the log | `ReadIndex`, `releaseReads` |
| Exactly-once writes | client sessions (id + sequence number) replayed from a deterministic, snapshot-persisted dedup table | `internal/kv/store.go` |
| Group commit | many concurrent proposals share one fsync | `handlePropose` |

Design choice worth reading: all Raft state is owned by **one goroutine** (an event loop). There are no locks around
consensus state, so each handler reads as a plain sequential program. Committed entries go to a separate applier
goroutine so a slow state machine can never stall consensus.

## How it is tested

```powershell
go test ./...            # ~35 s
go test -race ./...      # with the race detector (needs a C compiler on Windows)
go test -run TestChaos -v ./internal/testcluster/    # just the chaos tests, with their statistics
```

* **Protocol unit tests** (`internal/raft`): conflict hints, "a duplicate request must not truncate newer entries",
  "never truncate committed entries", the figure-8 commit rule, vote rules, snapshot rules, and a WAL crash test that
  cuts the final record at **every possible byte offset**.
* **Cluster tests** (simulated network, real files on disk): one leader per term, failover, no progress without a
  majority, a partitioned leader that **cannot serve reads or commit writes**, its uncommitted "ghost" write
  vanishing after the partition heals, Pre-Vote, lagging follower catch-up via snapshot, full-cluster restart,
  exactly-once under retries and failover, and a write overwritten by a new leader that must never be acknowledged.
* **Chaos + linearizability**: 5 concurrent clients hammer the cluster for 6 seconds while an adversary randomly
  crashes nodes, restarts them, isolates nodes, splits the network and drops 15% of messages (a typical run injects
  ~10 crashes and ~11 partitions and pushes the term past 6). Every operation is recorded with start and end times, and
  a checker (`internal/lincheck`) decides whether the whole history could have come from a single correct register.
  Operations whose outcome the client never learned (timeouts during a crash) are handled correctly. It runs in three
  configurations (5 nodes, 5 nodes with aggressive snapshots, 3 nodes).
* **Real processes and real sockets**: HTTP integration tests, plus a manual run of three `kvd` processes with
  `kill -9` on the leader, restart, snapshots and a full-cluster restart.

### Do the tests actually catch bugs?

I deliberately broke the implementation to check. All 12 injected bugs were caught, among them: reads served
without confirming leadership, Pre-Vote disabled, CheckQuorum disabled, duplicate requests applied twice, the
figure-8 commit rule removed, votes not persisted before replying, followers committing unverified entries, and
conflicting log entries never being overwritten. The chaos test on its own caught the stale-read bug on its first run.

## Limits (this is a teaching-grade implementation)

* **Membership is static.** The node set is fixed at startup (no adding or removing nodes at runtime; that needs
  joint consensus or single-server changes).
* Snapshots travel in **one message**, so the whole state must fit in memory and in one HTTP body (max 64 MB).
* Plain HTTP between nodes, protected only by a shared secret. Put it behind a VPN or TLS proxy on untrusted networks.
* The shared secret must be at least 32 bytes, but this does not encrypt traffic.
* Safety does not depend on clocks, but liveness needs timeouts to be larger than your network round trip
  (defaults: 50 ms heartbeat, 300-600 ms election timeout).
* The linearizability checker is exponential in the worst case, so the chaos test uses 14 keys with at most 40
  operations each. It reports "inconclusive" rather than hanging if a history is too concurrent.
* Developed and tested on **Linux**. The three programs cross-compile for Windows (`GOOS=windows`), but I have not
  run them on Windows.
* Client API routes require a shared bearer token, but there are no per-user identities or fine-grained authorization policies. Tokens are shared cluster-wide. There is no built-in TLS, no rate
  limiting and no metrics. Do not expose node ports to the public internet; use private networking and a separately
  authenticated, TLS-protected gateway.

## Experiments worth trying

1. `kill leader` repeatedly in the demo while a `put` loop runs in a second terminal against `kvd`.
2. `isolate leader`, then `put`: see the timeout. `sget` from the isolated node afterwards: see the stale value.
3. In a 5-node demo (`-n 5`) kill two nodes (still works), then a third (writes stop), then `start` one (they resume).
4. `drop 0.3` and keep writing: Raft retries and still converges.
5. Read `handleAppendEntries` next to figure 2 of the Raft paper. The code follows its structure.

## Layout

```
cmd/raftdemo     interactive in-process cluster with fault injection
cmd/kvd          one real node (HTTP)          cmd/kvctl   command-line client
client/          Go client library (leader discovery, redirects, retries, exactly-once)
internal/raft    the consensus core: node.go (algorithm), wal.go (storage), types.go
internal/kv      the replicated state machine (put/del/cas/incr + sessions)
internal/server  node = raft + kv, typed API and the HTTP front end
internal/transport  Raft RPCs over HTTP        internal/simnet   simulated network
internal/lincheck   linearizability checker    internal/testcluster   cluster harness + chaos tests
```

Reference: Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm* (the Raft paper).
