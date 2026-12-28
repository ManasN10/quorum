# Quorum

[![ci](https://github.com/ManasN10/quorum/actions/workflows/ci.yml/badge.svg)](https://github.com/ManasN10/quorum/actions/workflows/ci.yml)

**Does a replicated store stay correct under every failure thrown at it, and how long does failover take?** This is Raft written from the paper in Go, a key-value store on top, a simulator that can replay any schedule of failures, and a test that breaks real containers. So far it has stayed correct:

<!-- headline -->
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
<!-- /numbers -->

Clients, servers and proxies share that one machine, and every link between servers goes through Toxiproxy, so a real network of separate machines will give other numbers. All results, and the command behind each, are in [docs/RESULTS.md](docs/RESULTS.md).

## How sure is this?

- Passing runs are evidence, not proof. The simulator tried many schedules, not all of them.
- The checkers were tested too. Each of these bugs was planted on purpose and found by the simulator:

<!-- mutants -->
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
