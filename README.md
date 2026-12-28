# Quorum

[![ci](https://github.com/ManasN10/quorum/actions/workflows/ci.yml/badge.svg)](https://github.com/ManasN10/quorum/actions/workflows/ci.yml)

**Does a replicated store stay correct under every failure thrown at it, and how long does failover take?** This is Raft written from the paper in Go, a key-value store on top, a simulator that can replay any schedule of failures, and a test that breaks real containers. So far it has stayed correct:

<!-- headline -->
- **100,000 simulated runs, no violation.** Raft's five safety properties were checked after each of 320 million steps, through 845,686 crashes.
- **60 minutes of faults on real containers, no impossible answer.** 787 faults, 2,076,870 client requests, and Porcupine found a legal order for all of them.
- **Failover: 410 ms p50 and 581 ms p99 with 3 servers, 356 ms p50 and 482 ms p99 with 5 servers.** That is how long writes stopped after the leader was killed, with election timeouts of 300-600 ms, over 100 kills each.
<!-- /headline -->

## How it works

```mermaid
flowchart LR
  C[clients] -->|gRPC| KV[key-value server] --> R[raft core]
  R -->|1. save and sync| D[(disk)]
  R -->|2. then send| T{gRPC} --> O[other servers]
  R -->|3. then apply| SM[state machine]
  SIM[simulator] -. replaces clock, network and disk .-> R
  CH[chaos runner] -. kills, freezes, cuts, slows .-> T
  C --> H[(history)] --> P[Porcupine]
```

The Raft core is a pure function: one input in, one output out. It has no clock, socket, goroutine or map, and a test enforces that. So the simulator can run a whole cluster in one goroutine from one seed, and a failing seed replays step for step.

- **Writes** commit once a majority has them on disk. A leader only counts copies of entries from its own term, which is the rule of Figure 8 in the paper.
- **Retries** carry a client id and a sequence number, and run at most once, also after a crash or a snapshot.
- **Reads** are linearizable without touching the log: the leader confirms with one round of heartbeats that it still leads. No answer depends on a clock.
- **Late servers** catch up from the log, or from a snapshot if the log is gone.

## Run it

You need Go 1.27 and Docker.

```sh
make setup
make demo      # five servers: write, kill the leader, keep writing
make verify    # tests with the race detector and 2,000 simulated runs
```

`make sim SEED=7` prints everything that happens in one simulated run. `make chaos MIN=5` breaks the real cluster for five minutes.

## Measured

<!-- numbers -->
Machine: Intel(R) Xeon(R) Processor @ 2.10GHz, 4 cores, linux/amd64. Election timeout: 300-600 ms.

| Servers | Leader kills | Writes stopped, p50 | p99 | Shortest | Longest |
|---|---|---|---|---|---|
| 3 | 100 | 410 ms | 581 ms | 313 ms | 606 ms |
| 5 | 100 | 356 ms | 482 ms | 305 ms | 506 ms |

| Servers | Request | Clients | Per second | p50 | p99 |
|---|---|---|---|---|---|
| 3 | write | 1 | 728 | 1.3 ms | 2.6 ms |
| 3 | write | 16 | 4,613 | 3.3 ms | 6.8 ms |
| 3 | write | 128 | 11,377 | 10.6 ms | 22.1 ms |
| 3 | read | 1 | 1,349 | 0.7 ms | 1.5 ms |
| 3 | read | 16 | 6,476 | 2.3 ms | 6.1 ms |
| 3 | read | 128 | 15,178 | 7.6 ms | 21.1 ms |
| 5 | write | 1 | 653 | 1.5 ms | 2.7 ms |
| 5 | write | 16 | 3,757 | 4.0 ms | 8.3 ms |
| 5 | write | 128 | 9,484 | 12.8 ms | 26.2 ms |
| 5 | read | 1 | 1,060 | 0.9 ms | 2.1 ms |
| 5 | read | 16 | 6,136 | 2.4 ms | 6.2 ms |
| 5 | read | 128 | 14,998 | 7.8 ms | 20.7 ms |
<!-- /numbers -->

Clients, servers and proxies share that one machine, and every link between servers goes through Toxiproxy, so a real network of separate machines will give other numbers. All results, and the command behind each, are in [docs/RESULTS.md](docs/RESULTS.md).

## How sure is this?

- Passing runs are evidence, not proof. The simulator tried many schedules, not all of them.
- The checkers were tested too. Each of these bugs was planted on purpose and found by the simulator:

<!-- mutants -->
| Planted bug | Found | First failing seed | Broken rule |
|---|---|---|---|
| old-term-commit | yes | 4936 | leader completeness |
| vote-not-saved | yes | 1 | persist before send |
| vote-for-stale-log | yes | 859 | leader completeness |
| vote-twice | yes | 1 | election safety |
| commit-past-match | yes | 6 | state machine safety |
| no-log-check | yes | 5 | log matching |
| read-without-check | yes | 363 | linearizability |
| read-before-term-commit | yes | 63 | linearizability |
| no-sessions | yes | 1 | exactly once |
| sessions-lost-in-snapshot | yes | 1 | state machine safety |
| send-before-sync | yes | 1 | persist before send |
<!-- /mutants -->

- A stale-read bug planted in the real servers is rejected by the chaos test as well (`make mutant-chaos`).
- Killing a container does not lose writes that the operating system still holds. Power loss is covered by the simulator and by storage tests that stop before every disk operation and cut the log at every byte.
- Not covered: changing the members of a cluster, disks that silently return wrong data, and malicious servers.

## What went wrong

The full list is in [docs/INCIDENTS.md](docs/INCIDENTS.md).

1. **The simulator could not see stale reads.** With the leadership check removed, thousands of runs still passed. Freezing leaders and splitting the clients fixed that.
2. **A crash could keep a snapshot and forget its term.** A test that stops before every disk operation found it.
3. **The chaos test had the same blind spot as the simulator.** Clients never asked a server that had just lost its place. Now some reads go to a random server first.

## What could come next

- Adding and removing servers safely
- A live page that shows votes and log entries while servers are killed
- Faster reads with leases, with a clear note on the risk of wrong clocks

## Sources

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus Algorithm (Extended Version)*, 2014
- Diego Ongaro, *Consensus: Bridging Theory and Practice*, 2014
- [Porcupine](https://github.com/anishathalye/porcupine), the linearizability checker, and [Toxiproxy](https://github.com/Shopify/toxiproxy), which breaks the network

## AI assistance

Built with help from Claude (Anthropic) via Claude Code; I reviewed, tested and verified the code and results.
