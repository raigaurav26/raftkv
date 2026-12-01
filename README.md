# raftkv

[![CI](https://github.com/raigaurav26/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/raigaurav26/raftkv/actions/workflows/ci.yml)

A small replicated key-value store in plain Java, built on the
[Raft consensus algorithm](https://raft.github.io/raft.pdf). Three or five nodes keep the same
data; the cluster keeps accepting writes as long as a majority is up, and never loses a write it
has acknowledged.

The goal is a readable implementation of the core of Raft with tests that try hard to break it:
an in-process harness that partitions the network, drops and delays messages, and crashes nodes,
then checks Raft's safety properties.

## Features

- Leader election with randomized timeouts
- Log replication with fast conflict back-off
- Durable log and term/vote on disk, with CRC checks and crash recovery
- Snapshots, log compaction and InstallSnapshot
- HTTP API: `PUT`, `GET`, `DELETE /kv/{key}`, followers redirect to the leader
- Fault-injection test harness (partitions, drops, duplicates, reordering, crashes, torn writes) with replayable seeds
- Benchmark and a Docker Compose three-node cluster

## Tech

Java 21, Maven, JUnit 5. No frameworks in the core, so the consensus code stays easy to follow.

## Design notes

- **No threads or clocks in the consensus code.** `RaftNode` only reacts to `tick()` and
  `onMessage()`. Tests drive a whole cluster from one thread with a seeded random source, so a
  failing seed replays exactly. The runtime will call the same methods from a single event loop.
- **Commit rule from figure 8 of the paper.** A leader only commits an entry from its own term
  by counting replicas; older entries commit along with it. Each new leader appends a no-op so
  this happens straight away.
- **Fast back-off.** A follower that rejects AppendEntries returns a conflict index, so the
  leader skips a whole stale term per round trip instead of one entry.
- **Tests check Raft's safety properties directly**: one leader per term, log matching, and
  that no committed entry ever changes or disappears, over hundreds of seeded runs with random
  partitions and message loss.
- **Linearizable reads without writing to the log.** A read waits until the leader has
  confirmed with a majority, after the read arrived, that it still leads (read-index from
  Ongaro's thesis, section 6.4). A leader cut off from the cluster can never serve a stale
  value. Heartbeats carry a sequence number so a late reply to an old message cannot count.
- **One thread owns the Raft node.** In the server, the clock tick, incoming messages and client
  requests all run on a single event-loop thread, so the consensus code has no locks, exactly as in
  the tests. HTTP threads only decode, queue and wait. Sending is asynchronous and best effort
  (a slow or dead peer costs dropped messages, not blocked threads), and if the node hits an error
  it cannot reason about, such as a disk failure, the server stops itself and recovers from its
  files on restart.
- **Term and vote are saved before any reply leaves the node**, so a restart can never lead to
  two votes in one term. The state file is replaced atomically (temp file, fsync, rename,
  fsync the directory).
- **Crash tests restart nodes from their files.** The test cluster can kill a node as a power
  cut would (memory gone, queued messages lost, optionally a half-written last record on disk)
  and start it again with an empty state machine. The log is re-applied from the leader's commit
  index. Random runs mix crashes, partitions and message loss, and check every commit as it
  happens.
- **Snapshots trim the log.** After `snapshotThreshold` applied entries a node saves the state
  machine to a snapshot file and deletes the log entries it covers. The snapshot is durable first,
  so a crash in between only leaves a longer log, which is trimmed on startup.
- **Followers that fall behind the log get a snapshot (InstallSnapshot).** A leader keeps at most
  `snapshotThreshold` extra entries for a slow follower, so one dead node cannot make the log grow
  without bound. A follower further behind is sent the snapshot, once per election timeout while it
  has not answered, with plain heartbeats in between so it does not start an election. The follower
  saves the snapshot before touching its log, keeps log entries after it only if they agree with it,
  and ignores a snapshot it already covers. The snapshot travels in one message; the paper's chunking
  would only matter for very large state.
- **The log file tells a crash from corruption.** Every record has a length and a CRC32. A
  half-written last record can only come from a crash mid-write, was never acknowledged, and
  is trimmed on startup. A complete record with a bad checksum is real corruption, and the node
  refuses to start instead of guessing. Each AppendEntries batch costs one fsync.

## Architecture

```mermaid
flowchart LR
    C[Client] -->|"PUT / GET / DELETE /kv/key"| H
    subgraph Node["raftkv node (one per process)"]
        H[KvHttpHandler] -->|submit / readBarrier| L
        L{{"Event loop<br/>(single thread)"}} --> R[RaftNode<br/>election, replication,<br/>commit, snapshots]
        R -->|apply committed| SM[KvStateMachine]
        R --> LOG[(FileRaftLog<br/>len + CRC32, fsync)]
        R --> ST[(State and snapshot files<br/>term, vote, snapshot)]
        R <-->|RaftMessage| T[HttpTransport<br/>WireCodec binary]
    end
    T <-->|"POST /raft/rpc"| P2[Peer nodes]
```

`RaftNode` has no threads and no clock: it only reacts to `tick()` and `onMessage()`. That is what lets the
same code run under the deterministic test cluster, the chaos harness and the real HTTP server.

## Benchmark

`com.raftkv.bench.Bench` is a closed-loop load generator (N clients, one request in flight each, redirects
followed). Numbers below: three nodes as three JVMs on one 4-core Linux sandbox, fsync on for every
batch, 100-byte values, 1000 keys, load generator on the same machine, 8 s per run. Treat them as relative
numbers, not as a statement about real hardware or a real network.

| Workload | Clients | Throughput | p50 | p95 | p99 |
|---|---|---|---|---|---|
| writes | 1 | 636 ops/s | 1.4 ms | 2.3 ms | 3.7 ms |
| writes | 16 | 1,182 ops/s | 12.1 ms | 25.2 ms | 34.6 ms |
| writes | 64 | 2,757 ops/s | 18.9 ms | 33.9 ms | 44.2 ms |
| linearizable reads | 16 | 1,966 ops/s | 7.0 ms | 15.8 ms | 22.8 ms |
| mixed 70% reads / 30% writes | 16 | 1,341 ops/s | 10.9 ms | 20.6 ms | 26.5 ms |

```
scripts/run-cluster.sh &
java -cp target/classes com.raftkv.bench.Bench --mode write --clients 16 --seconds 8
```

Two problems the benchmark found and this commit fixes: a fixed pool of 8 HTTP threads starved under 16
concurrent writers (each handler blocks until commit, and the peer replies it waits for need the same
pool), so requests timed out after 5 s; and reads took about 44 ms because the JDK server's writes met TCP
Nagle plus delayed ACK. Requests now run on virtual threads and the server sets TCP_NODELAY: reads went
from 347 to 1,966 ops/s.

## Run a cluster

### Three processes by hand

```bash
mvn -q package -DskipTests
P=n1=http://127.0.0.1:8081,n2=http://127.0.0.1:8082,n3=http://127.0.0.1:8083
for n in n1 n2 n3; do
  java -cp target/classes com.raftkv.server.Main --id $n --data ./data/$n --bind 127.0.0.1 --peers $P &
done

curl -L -X PUT -d 'hello raft' localhost:8082/kv/greeting   # any node; -L follows the redirect to the leader
curl -L localhost:8083/kv/greeting                            # hello raft
curl -L -X DELETE localhost:8081/kv/greeting
curl localhost:8081/status                                    # role, term, leader, commit and snapshot index
```

### With the script

Three processes (builds the jar if needed, Ctrl-C stops all):

```
scripts/run-cluster.sh
curl -L -X PUT -d hello http://127.0.0.1:8081/kv/greeting
curl -L http://127.0.0.1:8082/kv/greeting
```

### With Docker Compose

Three containers with a volume each (add `127.0.0.1 n1 n2 n3` to `/etc/hosts` so the
leader redirect resolves from the host):

```
docker compose up --build
curl -L -X PUT -d hello http://n1:8081/kv/greeting
docker compose kill n1     # the others elect a new leader; data survives restart
```

### HTTP API

| Request | Result |
|---|---|
| `GET /kv/{key}` | `200` and the value, or `404`. Linearizable: never stale. |
| `PUT /kv/{key}` | The body is the value. `204` once committed on a majority. |
| `DELETE /kv/{key}` | `204`, or `404` if the key did not exist. |
| any of these on a follower | `307` with the leader's address in `Location`. |
| no leader known, or leadership changed mid-request | `503` with `Retry-After`. The write was not applied. |
| no majority reachable in time | `504`. The write **may or may not** apply; retrying is safe because `PUT` and `DELETE` are idempotent. |

Keys are 1 to 256 characters, values up to 1 MiB of UTF-8 (`400` / `413` otherwise). Node-to-node
messages go to `/raft/rpc` as a compact binary format that is validated strictly, since the
endpoint is reachable by anyone on the network. There is no authentication or TLS, so run the
cluster on a trusted network.

## Build

```bash
mvn verify
```

## Project layout

```
src/main/java/com/raftkv
├── core       NodeId, Role (state machine), Command, LogEntry, PersistentState (term + vote)
├── node       RaftNode (election, replication, commit rule, read barrier), RaftConfig, StateStore
├── storage    FileRaftLog (length + CRC32 records, fsync, compaction), FileStateStore, FileSnapshotStore
├── kv         KvStateMachine (the map), KvService (put / get / delete as futures)
├── log        RaftLog, the shared AppendEntries log rules, in-memory log
├── rpc        RequestVote, AppendEntries (+ replies, fast back-off hint), InstallSnapshot
├── transport  Transport interface, in-memory network (partitions, drops), WireCodec for the wire format
└── server     RaftServer (event loop + files + HTTP), HttpTransport, KvHttpHandler (client API), Main
```

## Fault-injection harness

`ChaosRunner` (under `src/test`) drives a whole cluster on a deterministic clock and network while a seeded
random schedule drops, duplicates and reorders messages, partitions the cluster, crashes nodes (sometimes with
a torn last write), restarts them from disk and stalls their clocks. Clients write and read throughout.
Raft's safety properties are checked after every step: one leader per term, log matching, leader
completeness, state machine safety, monotonic terms and indexes, and every acknowledged write present after
recovery. Profiles live in `ChaosProfile` (calm, lossy network, partitions, crashes, snapshots, nasty 3-node).

```
mvn test -Dtest=ChaosTest                                   # 8 seeds per profile
mvn test -Dtest=ChaosTest -Dchaos.seeds=200                 # soak
mvn test -Dtest=ChaosTest -Dchaos.profile=partitions -Dchaos.seed=1000   # replay one failure
```

A failure prints the profile, seed, the last fault events and the replay command. The suite catches
deliberately injected bugs (a vote without the up-to-date check, a follower committing past what the leader
sent).

## Roadmap

See [docs/PLAN.md](docs/PLAN.md) for the day-by-day plan.

- [x] Day 1: skeleton, core types, in-memory log, CI
- [x] Day 2: RPC messages and transport
- [x] Day 3: leader election
- [x] Day 4: log replication and commit
- [x] Day 5: key-value state machine
- [x] Day 6: persistent log and state
- [x] Day 7: crash recovery
- [x] Day 8: snapshots and log compaction
- [x] Day 9: InstallSnapshot
- [x] Day 10: HTTP API and node-to-node transport
- [x] Day 11: fault-injection harness
- [x] Day 12: runnable cluster (scripts, Docker Compose)
- [x] Day 13: architecture diagram and benchmark
- [x] Day 14: polish
