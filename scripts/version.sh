#!/bin/bash
# Names the server code by its content, tests left out. Results carry this
# name, so a number always belongs to the code that produced it.
set -euo pipefail
cd "$(dirname "$0")/.."
ls raft/*.go kv/*.go storage/*.go transport/*.go proto/*.proto cmd/quorumd/*.go deploy/{compose.yaml,Dockerfile,toxiproxy.json} go.mod |
  grep -v _test | xargs cat | shasum -a 256 | cut -c1-12
