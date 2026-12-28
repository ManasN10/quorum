#!/bin/bash
# Breaks a real cluster for the wanted minutes and checks what clients saw.
# The report is saved after every five minutes, so running it again with the
# same code goes on where it stopped.
set -euo pipefail
cd "$(dirname "$0")/.."
minutes=$1
version=$(scripts/version.sh)
mkdir -p data/chaos results
state=data/chaos.json
if [ "$minutes" -ge 60 ]; then state=results/chaos.json; fi
scripts/image.sh
go run ./cmd/chaosrun -minutes "$minutes" -version "$version" -state "$state"
