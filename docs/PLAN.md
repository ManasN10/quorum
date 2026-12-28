# Plan and progress

How to resume: continue at the first unchecked box. Long runs save their
progress in `results/` and pick up where they stopped.

Times are UTC. Estimate for all building: 1.5 to 2 hours, plus 4 to 8 hours of unattended runs.

- [x] **M0 Simulator** (started December 27, 2026, 23:40)
  - [x] Fake clock, network with loss, duplicates, long delays and one-way cuts
  - [x] Trace hash; the same seed gives byte-identical traces
- [x] **M1 Election** (done December 27, 23:56, in one branch with M2, M3 and the core of M5)
  - [x] Terms, votes, pre-vote, random timeouts, persistence, stepping down without a majority
- [x] **M2 Replication**
  - [x] Log matching, commit rule, fast conflict search; 10,000 seeds clean
  - [x] `make mutant-commit` finds the planted bug; `make mutants` finds eleven
- [x] **M3 Key-value service**
  - [x] State machine, sessions, read-index reads, Porcupine on every simulated history
- [ ] **M4 Real cluster**: gRPC, disk storage, containers, chaos, Porcupine
- [ ] **M5 Snapshots**
  - [x] Compaction, install and catch-up in the core and the simulator
  - [ ] The same on real disks and containers
- [ ] **M6 Measure**: 100,000 seeds, one hour of chaos, failover, throughput
- [ ] **M7 Publish**: README, release check
