#!/bin/bash
# Starts five servers, writes, kills the leader, and keeps writing.
set -euo pipefail
cd "$(dirname "$0")/.."
compose="docker compose -f deploy/compose.yaml"
go build -o bin/quorumctl ./cmd/quorumctl
scripts/image.sh > /dev/null
$compose down -v -t 1 > /dev/null 2>&1
$compose up -d > /dev/null 2>&1

echo "Five servers are up. Writing city=Paris."
bin/quorumctl put city Paris
sleep 0.3
bin/quorumctl status
leader=$(bin/quorumctl status | awk '$2 == "leader" {print $1}')

echo; echo "Killing server $leader, the leader, and writing city=Rome at once."
docker kill "quorum-n$leader" > /dev/null
bin/quorumctl cas city Paris Rome
bin/quorumctl status

echo; echo "Server $leader comes back and catches up."
docker start "quorum-n$leader" > /dev/null
sleep 2
bin/quorumctl status
value=$(bin/quorumctl get city)
echo "city=$value"
[ "$value" = Rome ]
echo; echo "Try it: bin/quorumctl put KEY VALUE. Stop everything with: make down"
