# Results

Measured results only. The tables are copied from `results/` by `make report`, and `make release-check` fails if they differ.

## Acceptance

Checked on December 28, 2026. The code under test is named by its content (`version` in each file); it is the code of commit `f564093`.

| ID | Result | Evidence |
|---|---|---|
| AC1 | Pass | `make sim SEEDS=100000`: `results/sim.json`, no failed seed |
| AC2 | Pass | `make chaos MIN=60`: `results/chaos.json`, Porcupine says Ok for every segment |
| AC3 | Pass | `make mutant-commit` prints a failing seed, and the same seed is clean with the correct rule |
| AC4 | Pass | `make sim SEED=...` plays the seed twice and compares the trace hashes; `TestReplayIsExact` compares whole traces |
| AC5 | Pass | `make bench`: `results/bench.json`, 3 and 5 nodes |
| AC6 | Pass | `TestDroppedRepliesNeverApplyTwice`, and the exactly-once check in every simulated run |
| AC7 | Pass | `TestFarBehindServerCatchesUp`, by log and by snapshot; the chaos run waits for every server to level after each segment |

"Pass" says what was tested, not that no bug exists.

## Simulator

`make sim SEEDS=100000`, saved in `results/sim.json`

<!-- sim -->
| Simulated | Count |
|---|---|
| Seeds, all clean | 100,000 |
| Raft steps, each followed by the checks | 320,365,669 |
| Terms with a leader | 534,543 |
| Committed entries | 4,980,209 |
| Crashes | 845,686 |
| Crashes that lost unsynced writes | 225,872 |
| Frozen processes | 349,815 |
| Follower logs partly overwritten | 144,349 |
| Snapshots installed from a leader | 160,021 |
| Servers 20 or more entries behind at the end of the faults, all caught up | 32,441 |
| Client requests | 6,320,832 |
| Repeats answered without running again, counted on every server | 4,140,091 |
| Time | 188 s on 4 cores |
<!-- /sim -->

## Planted bugs

`make mutants`, saved in `results/mutants.csv`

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

## Chaos on real containers

`make chaos MIN=60`, saved in `results/chaos.json`

<!-- chaos -->
60 minutes in 12 segments, 5 servers, 10 clients. Porcupine: **Ok** for every segment.

| Real containers | Count |
|---|---|
| Client requests | 2,076,870 |
| Requests that never got an answer | 0 |
| Calls made for them, retries included | 3,063,560 |
| New terms | 437 |
| Snapshots installed from a leader | 816 |
| Longest time to level after a segment | 1.7 s |
| Fault: kill leader | 88 |
| Fault: kill two servers | 90 |
| Fault: kill every server | 86 |
| Fault: freeze leader | 87 |
| Fault: cut off leader | 89 |
| Fault: split in two | 87 |
| Fault: one-way cuts | 86 |
| Fault: slow links | 87 |
| Fault: drop replies to clients | 87 |
<!-- /chaos -->

## Failover and throughput

`make bench`, saved in `results/bench.json`. Failover is the longest time between two confirmed writes of one client around a `docker kill` of the leader. Throughput clients send their next request when the last one is answered; values are 100 bytes. Nothing else was running.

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
