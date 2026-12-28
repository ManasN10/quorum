#!/bin/bash
# Plays many seeds in parallel. Progress is saved after every 1,000 seeds, so
# running it again with the same code goes on where it stopped.
set -euo pipefail
cd "$(dirname "$0")/.."
seeds=$1
# The version covers only the code that a run depends on.
version=$(ls raft/*.go sim/*.go | grep -v _test | xargs cat go.mod kv/statemachine.go kv/sessions.go kv/replica.go chaos/check.go | shasum -a 256 | cut -c1-12)
mkdir -p data results
state=data/sim.json
if [ "$seeds" -ge 100000 ]; then state=results/sim.json; fi
go run ./cmd/simrun -seeds "$seeds" -version "$version" -state "$state"
