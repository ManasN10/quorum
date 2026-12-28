#!/bin/bash
# Measures failover and throughput. Close other programs first.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p results
scripts/image.sh
go run ./cmd/benchrun -version "$(scripts/version.sh)" -out results/bench.json
