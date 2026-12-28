# Quorum: architecture

> How `SPEC.md` gets built. If the two disagree, `SPEC.md` wins.

Versions were checked on December 27, 2026. Pin exact versions in the lockfile during setup, and use the newest patch release of the version shown.

## 1. System at a glance

```mermaid
flowchart LR
  C[clients] -->|gRPC| KV[kv server] --> R[raft core]
  R -->|messages out| T{transport} --> R2[other nodes]
  R -->|persist first| D[(disk)]
  R -->|committed| SM[state machine]
  SIM[simulator] -.replaces transport, clock, disk.-> R
  CH[chaos runner] --> N[5 containers via Toxiproxy]
  C --> H[(history)] --> PC[Porcupine]
```

## 2. Tech stack

| Tool | Version | Job, and why this one |
|---|---|---|
| Go | 1.27 | Servers, simulator, tools |
| gRPC, Protocol Buffers | 1.86, proto3 | Messages |
| Porcupine | 1.3 | Linearizability checker |
| Toxiproxy | 2.13 | Delay, cut and slow links between containers |
| Docker Compose | Current | Five nodes plus proxies |
| Prometheus | 3.17 | Leader changes, commit time |

## 3. Folder tree

```text
quorum/
  proto/{raft,kv}.proto
  raft/        # pure: no goroutines, sockets, clocks or maps
    node.go  election.go  replicate.go  commitrule.go  snapshot.go  read.go  log.go  types.go
  storage/     # disk log, hard state, snapshots
  kv/          # statemachine.go  sessions.go  replica.go (all pure)  server.go  client.go  metrics.go
  transport/   # gRPC
  sim/         # engine.go (clock)  network.go  disk.go  faults.go  cluster.go  client.go  invariants.go  regressions.txt
  chaos/       # cluster.go  nemesis.go  workload.go  history.go  check.go  run.go  bench.go
  cmd/{quorumd,quorumctl,simrun,chaosrun,benchrun,report}/
  deploy/      # compose.yaml  toxiproxy.json  Dockerfile  prometheus.yaml
  scripts/     # what the Makefile calls
  results/     # measured numbers, written only by scripts
```

Every repo also has `README.md`, `SPEC.md`, `ARCHITECTURE.md`, `Makefile`, `.env.example`, `.github/workflows/ci.yml`, and `docs/` with `PLAN.md`, `DECISIONS.md`, `INCIDENTS.md` and `RESULTS.md`.

## 4. Data and external services

| Source or service | Access | Limits and traps |
|---|---|---|
| Raft paper and dissertation | Public PDFs | Figure 2 is the specification. Every rule in code cites its line |
| Workload | Generated reads, writes and compare-and-swaps on 5 keys | Few keys make conflicts likely, which the checker needs |

## 5. Schemas and interfaces

```go
type Input  struct { Tick bool; Msg *Message; Propose *Entry; ReadIndex *ReadReq }
type Output struct {
    HardState *HardState; Entries []Entry; Snapshot *Snapshot  // persist these first
    Messages  []Message; Committed []Entry; ReadStates []ReadState
}
func (n *Node) Step(in Input) Output
```
```protobuf
service Raft { rpc RequestVote(VoteReq) returns (VoteResp);
               rpc AppendEntries(AppendReq) returns (AppendResp);
               rpc InstallSnapshot(stream SnapChunk) returns (SnapResp); }
service KV   { rpc Get(GetReq) returns (GetResp);
               rpc Put(PutReq) returns (PutResp);
               rpc CompareAndSwap(CasReq) returns (CasResp); }
message RequestId { string client_id = 1; uint64 seq = 2; }
```
Durable: `current_term`, `voted_for`, `log[]`. In memory: `commit_index`, `last_applied`, `next_index[]`, `match_index[]`.

## 6. Core logic

**Rule zero.** The caller persists `HardState` and `Entries` and syncs, before sending any `Messages`.

**Commit rule.** A leader commits index N only if a majority stores it **and** the entry is from the leader's current term. Older entries commit along with it.

**Conflicts.** A follower that rejects an append returns the conflicting term and its first index, so the leader can skip back a term at a time.

**Sessions.** The state machine stores each client's last sequence number and reply. A repeat returns the saved reply. Sessions are part of snapshots.

**Reads.** The leader notes its commit index, confirms leadership with one round of heartbeats, waits until that index is applied, then answers.

**Safety checks after every step:** one leader per term, leaders only append, matching logs, leader completeness, and state machine safety.

**Simulated faults:** delay, loss, duplication, reordering, partitions (including one-way), crashes with loss of unsynced writes, slow disks and uneven clocks.

**Histories.** Record invoke and return for each operation. A timeout is unknown: leave its return open to the end of the history. Check each key separately to keep Porcupine fast.

## 7. Environment variables

"Human" means a person must create the value. Everything else has a working default in `.env.example`.

| Variable | Purpose | Who | Where it goes |
|---|---|---|---|
| `QUORUM_ID` | Node number | Set by Compose | Compose file |
| `QUORUM_PEERS` | Peer addresses | Set by Compose | Compose file |
| `QUORUM_DATA` | Disk folder | Default `/data` | Compose file |
| `QUORUM_ELECTION_MS` | Election timeout range | Default `300-600` | Compose file |
| `QUORUM_NODES` | Use only the first servers of the peer list | Default 5 | Compose file |
| `QUORUM_SNAPSHOT_EVERY` | Applied entries between snapshots | Default 10000 | Compose file |

## 8. Commands

| Command | What it does |
|---|---|
| `make setup` | Tools, code generation, hooks |
| `make verify` | Format, vet, race-enabled tests, 2,000 seeds |
| `make demo` | Start 5 nodes, write, kill the leader, keep writing |
| `make sim SEEDS=100000` | Long simulation in parallel |
| `make sim SEED=...` | Replay one seed with a trace |
| `make chaos MIN=60` | Fault injection on containers, then Porcupine |
| `make mutant-commit` | Build with the broken commit rule and find it |
| `make mutants` | Plant eleven bugs, one at a time, and find each in the simulator |
| `make mutant-chaos` | Plant a stale-read bug in real servers and find it with chaos |
| `make bench` | Failover and throughput |
| `make report` | Copy numbers from `results/` into the README and `docs/RESULTS.md` |
| `make release-check` | Fresh clone, full verify, README numbers against result files, AI assistance note, secrets scan |
| `make clean-data` | List downloaded and rebuilt data with sizes, then delete it. Results and fixtures stay |

## 9. Testing

- **Table tests** for each message type, from the paper's rules.
- **Scenarios** taken from the paper, including the one that shows why the commit rule exists.
- **Storage:** crash between any two writes, then reopen.
- **Purity:** a lint rule bans `time`, `go`, `net` and `math/rand` inside `raft/`.

## 10. Failure handling

| What goes wrong | What the system does |
|---|---|
| Disk write fails | Node stops. A node that can't remember its vote is dangerous |
| Leader loses its majority | Stops confirming writes, and steps down after an election timeout |
| Client can't reach the leader | Tries others with the same request ID |
| Porcupine runs out of time | Shorter histories and fewer clients per key. "Unknown" isn't a pass |

## 11. Decisions already made

| Decision | Why | Reconsider when |
|---|---|---|
| Pure core | Makes simulation possible |  |
| Own simulator | Any schedule can be replayed exactly |  |
| Read-index, not leases | Correct with bad clocks | Read latency becomes the focus |

## 12. Cost and limits

$0. The long simulation uses all cores for up to a few hours. Run it overnight.

Downloaded and rebuilt data stays in `data/`, out of git. `make clean-data` frees that space once the results are saved.

## 13. Extension points

New work goes through these, so what already works keeps working.

| To add | Do this | Keep stable |
|---|---|---|
| Raft feature | New input or output type in the pure core | No clocks, sockets or goroutines there |
| Fault | Add to `sim/faults.go` or `chaos/nemesis.go` | Saved failing seeds still replay |
| State machine | Anything with `Apply` and `Snapshot` | Client sessions stay inside it |
