# Decisions

Small design choices: what, why, and how to undo each one.

| Date | Decision | Why | To undo |
|---|---|---|---|
| 2026-12-27 | Simulator random numbers come from one PCG generator in `math/rand/v2` | Its output is fixed by its documented algorithm, so seeds stay valid across Go versions | Swap it in `sim/engine.go`; saved seeds then mean different runs |
| 2026-12-27 | Replays are compared by SHA-256 over binary event records, with a readable trace on request | Hashing is cheap enough to leave on for every seed | `sim/trace.go` |
| 2026-12-27 | Election, replication, the key-value state machine and snapshots were built in one branch | They share one log structure, and the simulator exercises them together from the first run | Not needed |
| 2026-12-27 | One append in flight per follower; new entries wait and go together | Batches by itself under load, and keeps the core simple | Add a window in `raft/replicate.go` |
| 2026-12-27 | Compaction drops the whole log up to the snapshot | Simple. A slightly late follower may get a snapshot, which is small here | Keep a tail of entries in `raft/snapshot.go` |
| 2026-12-27 | A client has one open request at a time, and sessions never expire | One saved reply per client is then enough. Memory grows with the number of clients ever seen | Expire sessions through a log entry, never through a local clock |
| 2026-12-27 | A write returns the value the key had before | Gives the checker more to catch, at no cost | Drop the fields from the replies |
| 2026-12-27 | At most 8 requests per simulated run end without an answer | Each one stays open to the end of the history, and Porcupine's time grows steeply with their number | `maxGivenUp` in `sim/client.go` |
| 2026-12-28 | Toxiproxy is built from its Go module into our own image | One image, one build, the pinned version, and no second registry | Use `ghcr.io/shopify/toxiproxy:2.13.0` in `deploy/compose.yaml` |
| 2026-12-28 | Every directed link between servers has its own proxy port | Lets a request arrive while its answer is lost, not only clean splits | `deploy/toxiproxy.json` |
| 2026-12-28 | Chaos clients use new keys every 10 seconds, and look back at old ones now and then | Keeps each Porcupine history short enough to finish. "Unknown" is not a pass | `epoch` in `chaos/workload.go` |
| 2026-12-28 | The hour of chaos runs in five-minute segments, each checked and saved | It can be resumed after an interruption. The cluster keeps running between segments of one session | `-segment` of `chaosrun` |
| 2026-12-28 | Opening the log drops everything after the first damaged record | A torn end is normal after a crash. Damage in the middle looks the same, so silent disk corruption is not covered | Mirror or scrub the log |
| 2026-12-28 | `QUORUM_NODES` and `QUORUM_SNAPSHOT_EVERY` were added to the settings | One Compose file serves 3 and 5 nodes, and the chaos run can force snapshots | Remove from `cmd/quorumd` |
