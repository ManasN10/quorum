# Decisions

Small design choices: what, why, and how to undo each one.

| Date | Decision | Why | To undo |
|---|---|---|---|
| 2026-12-27 | Simulator random numbers come from one PCG generator in `math/rand/v2` | Its output is fixed by its documented algorithm, so seeds stay valid across Go versions | Swap it in `sim/engine.go`; saved seeds then mean different runs |
| 2026-12-27 | Replays are compared by SHA-256 over binary event records, with a readable trace on request | Hashing is cheap enough to leave on for every seed | `sim/trace.go` |
| 2026-12-28 | Election, replication, the key-value state machine and snapshots were built in one branch | They share one log structure, and the simulator exercises them together from the first run | Not needed |
| 2026-12-28 | One append in flight per follower; new entries wait and go together | Batches by itself under load, and keeps the core simple | Add a window in `raft/replicate.go` |
| 2026-12-28 | Compaction drops the whole log up to the snapshot | Simple. A slightly late follower may get a snapshot, which is small here | Keep a tail of entries in `raft/snapshot.go` |
| 2026-12-28 | A client has one open request at a time, and sessions never expire | One saved reply per client is then enough. Memory grows with the number of clients ever seen | Expire sessions through a log entry, never through a local clock |
| 2026-12-28 | A write returns the value the key had before | Gives the checker more to catch, at no cost | Drop the fields from the replies |
| 2026-12-28 | At most 8 requests per simulated run end without an answer | Each one stays open to the end of the history, and Porcupine's time grows steeply with their number | `maxGivenUp` in `sim/client.go` |
