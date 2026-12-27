# Plan and progress

How to resume: continue at the first unchecked box. Long runs save their
progress in `results/` and pick up where they stopped.

Times are UTC. Estimate for all building: 1.5 to 2 hours, plus 4 to 8 hours of unattended runs.

- [x] **M0 Simulator** (started December 27, 2026, 23:40)
  - [x] Fake clock, network with loss, duplicates, long delays and one-way cuts
  - [x] Trace hash; the same seed gives byte-identical traces
- [ ] **M1 Election**: terms, votes, pre-vote, timeouts, persistence; 10,000 clean seeds
- [ ] **M2 Replication**: log matching, commit rule, conflicts; planted bug found; 10,000 clean seeds
- [ ] **M3 Key-value service**: state machine, sessions, read-index reads
- [ ] **M4 Real cluster**: gRPC, disk storage, containers, chaos, Porcupine
- [ ] **M5 Snapshots**: compaction, install, catch-up
- [ ] **M6 Measure**: 100,000 seeds, one hour of chaos, failover, throughput
- [ ] **M7 Publish**: README, release check
