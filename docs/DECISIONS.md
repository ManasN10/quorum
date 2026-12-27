# Decisions

Small design choices: what, why, and how to undo each one.

| Date | Decision | Why | To undo |
|---|---|---|---|
| 2026-12-27 | Simulator random numbers come from one PCG generator in `math/rand/v2` | Its output is fixed by its documented algorithm, so seeds stay valid across Go versions | Swap it in `sim/engine.go`; saved seeds then mean different runs |
| 2026-12-27 | Replays are compared by SHA-256 over binary event records, with a readable trace on request | Hashing is cheap enough to leave on for every seed | `sim/trace.go` |
