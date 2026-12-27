# Quorum: spec

> Five servers that keep identical data while machines die and networks split, checked against recorded histories.

**Project 17 of 30** · Systems · Repo: `quorum` · Spec version 3, December 27, 2026

This file is the single source of truth for what to build and what "done" means. How it's built is in `ARCHITECTURE.md`.

## 1. Overview

Systems like etcd keep working when servers fail because the servers vote on every change. The Raft protocol describes how. It's famous for being understandable and still easy to get subtly wrong. This project implements it from the paper, tests it in a simulator that can replay any schedule, then breaks real containers and checks that clients never saw an impossible answer.

**The question:** does it stay correct under every failure thrown at it, and how long does failover take?

**Output:** a replicated key-value store, a deterministic simulator, and measured failover times.

**Audience:** distributed systems and backend recruiters.

## 2. Goals

- **G1.** Implement leader election, log replication, persistence and snapshots.
- **G2.** Check Raft's five safety properties after every simulated step.
- **G3.** Check real client histories for linearizability.
- **G4.** Prove the checkers work by planting a known bug.
- **G5.** Measure failover and throughput at 3 and 5 nodes.

## 3. Non-goals

- Changing cluster membership.
- Sharding or multiple groups.
- Copying an existing Raft library.
- Tolerating malicious nodes.

## 4. Deliverables

1. Raft core as a pure state machine.
2. Seeded simulator with fault schedules.
3. Key-value service with exactly-once client requests.
4. Chaos runner for five containers, with Porcupine checks.
5. Report: failover time, throughput, planted-bug result.

## 5. Acceptance criteria

The project is done when every row is true, with evidence in `docs/RESULTS.md`. Thresholds are targets to test against, not results. If one is missed, publish the measured value and the reason.

| ID | Must be true | How it is checked | Type |
|---|---|---|---|
| AC1 | 100,000 simulated seeds hold all five safety properties after every step | `make sim SEEDS=100000` | Build |
| AC2 | One hour of chaos on real containers gives a linearizable history | `make chaos MIN=60`, Porcupine result | Build |
| AC3 | Breaking the commit rule on purpose is found by the simulator | `make mutant-commit` prints a failing seed | Build |
| AC4 | Any failing seed replays step for step | `make sim SEED=...`, same trace hash twice | Build |
| AC5 | Failover time (p50 and p99) and throughput are reported at 3 and 5 nodes | `make bench` | Build |
| AC6 | A retried request is never applied twice | Test with dropped replies | Build |
| AC7 | A restarted or far-behind node catches up, by log or snapshot | Simulator scenario and chaos run | Build |

## 6. Build plan

**Build this as fast as quality allows.** There's no deadline and no padding. It's ready when the rows in section 5 are met, whether that takes 30 minutes or two days, and nothing in section 5 gets cut to save time.

| Part | Estimate |
|---|---|
| Building, including tests and fixes | 1.5 to 2 hours |
| Runs unattended | 4 to 8 hours: 100,000 simulated seeds and an hour of chaos |
| Owner's time | 10 minutes: reading the results |
| Ready to publish | Next day |

These are estimates made before building. They leave out pauses for usage limits. Building and unattended runs overlap. Actual times go in `docs/PLAN.md`.

**Fastest order:** write the simulator first. From the first election onward, a background run tries new seeds without stopping while the next feature is built.

| ID | Milestone | Work | Done when |
|---|---|---|---|
| M0 | Simulator | Fake network and clock, a trivial protocol, trace and replay | Same seed gives the same trace hash |
| M1 | Election | Terms, votes, timeouts, persistence | One leader per term over 10,000 seeds |
| M2 | Replication | Log matching, commit rule, conflicts | AC3 passes, and 10,000 seeds are clean |
| M3 | Key-value service | State machine, sessions, linearizable reads | AC6 passes in the simulator |
| M4 | Real cluster | gRPC, disk storage, containers, chaos, Porcupine | AC1, AC2 and AC4 pass |
| M5 | Snapshots | Compaction, install, catch-up | AC7 passes |
| M6 | Measure | Failover, throughput, report | AC5 passes |
| M7 | **Publish** | README, final check from a fresh clone, tag `v1.0.0` | Every Build row has evidence, `make release-check` passes, and the owner makes the repo public |

**M0 is a gate.** M0 must show byte-identical replays. If anything uses a real clock, a goroutine or map order inside the core, fix that first, or later bugs can't be reproduced.

## 7. Rules for data and claims

- Work from the Raft paper and dissertation. Don't read or copy other implementations while building the core.
- "100,000 seeds passed" isn't a proof. Say what was tested.
- Report failover at a stated election timeout. The number means nothing without it.

## 8. Changes from the original plan

| Plan said | Now | Why |
|---|---|---|
| Election with random timeouts | Added pre-vote | A node returning from a partition otherwise forces a needless election |
| Leadership check for reads | Read-index, plus an empty entry when a leader starts | Without that entry, a new leader can serve stale reads |
| Skew clocks | Safe by design, since reads never depend on time limits | Lease reads would be faster and unsafe under skew |

## 9. Decisions open to the owner

None blocking.

## 10. Later versions

The project is complete without these. Each can be added at any time, in any order. `ARCHITECTURE.md` section 13 shows where each kind of change goes.

| Feature | What it adds | Where it plugs in |
|---|---|---|
| Changing members | Add and remove servers safely | New entry type in the log |
| Live demo page | Watch votes and log entries as nodes are killed | Reads metrics and traces; new page |
| Faster reads | Leases, with a clear note on clock risk | New option beside read-index |
