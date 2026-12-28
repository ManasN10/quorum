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
- [x] **M4 Real cluster** (December 27, 23:56, to December 28, 00:35)
  - [x] Disk storage, gRPC, five containers with a proxy on every link
  - [x] Chaos runner with Porcupine; `make mutant-chaos` shows it can fail
- [x] **M5 Snapshots**: on real disks and containers too; the chaos run installs them all the time
- [x] **M6 Measure**
  - [x] 100,000 seeds (3 minutes, estimated at hours)
  - [x] One hour of chaos (December 28, 00:15 to 01:18; `make chaos MIN=60` resumes it)
  - [x] Failover and throughput (`make bench`)
- [ ] **M7 Publish**
  - [x] README, `make release-check` from a fresh clone
  - [x] Owner's review (December 28)
  - [ ] Release `v1.0.0`, then switch the repo to public on GitHub
