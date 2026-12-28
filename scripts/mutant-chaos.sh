#!/bin/bash
# Lets leaders answer reads without checking that they still lead, runs the
# chaos test against that, and succeeds only if Porcupine rejects a history.
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf -- "${work:?}"' EXIT
cp -r go.mod go.sum raft kv storage transport proto chaos cmd deploy scripts "$work"
cd "$work"
sed -i.bak 's/if yes < n.quorum() {/if yes < 1 {/' raft/read.go
if cmp -s raft/read.go raft/read.go.bak; then echo "the bug could not be planted"; exit 2; fi
scripts/image.sh
mkdir -p data/chaos
if go run ./cmd/chaosrun -minutes 5 -segment 1m > out.txt 2>&1; then
  cat out.txt; echo "NOT FOUND"; exit 1
fi
cat out.txt
grep -q Illegal out.txt && echo "Found: Porcupine rejected the history."
