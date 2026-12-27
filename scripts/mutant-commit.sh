#!/bin/bash
# Builds with the broken commit rule and succeeds only if the simulator finds
# it. Then replays the failing seed with and without the planted bug.
set -euo pipefail
cd "$(dirname "$0")/.."
go build -tags mutant_commit -o bin/simrun-mutant ./cmd/simrun
go build -o bin/simrun ./cmd/simrun
if found=$(bin/simrun-mutant -seeds 100000 -stop-on-failure -summary); then
  echo "NOT FOUND in 100000 seeds"
  exit 1
fi
seed=$(cut -f3 <<< "$found")
echo "Found. First failing seed: $seed"
bin/simrun-mutant -seed "$seed" -quiet && { echo "the seed did not fail again"; exit 1; }
echo
echo "The same seed with the correct rule:"
bin/simrun -seed "$seed" -quiet
