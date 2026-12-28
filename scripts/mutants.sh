#!/bin/bash
# Plants one known bug at a time in a throwaway copy of the code and checks
# that the simulator finds it. Usage: scripts/mutants.sh [seeds]
set -euo pipefail
seeds=${1:-10000}
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf -- "${work:?}"' EXIT

# name | file | text to replace | replacement
mutants='old-term-commit|raft/commitrule.go|currentTermOnly = true|currentTermOnly = false
vote-not-saved|raft/node.go|now != before {|now.Term != before.Term {
vote-for-stale-log|raft/election.go|if !free \|\| !n.log.upToDate(m.LogIndex, m.LogTerm) {|if !free {
vote-twice|raft/election.go|free := n.vote == None \|\| n.vote == m.From|free := true
commit-past-match|raft/replicate.go|min(m.Commit, match)|min(m.Commit, n.log.lastIndex())
no-log-check|raft/replicate.go|!ok \|\| t != m.LogTerm|!ok \|\| t > m.LogTerm+1000
read-without-check|raft/read.go|if yes < n.quorum() {|if yes < 1 {
read-before-term-commit|raft/read.go|if n.commit < n.termStart {|if false {
no-sessions|kv/statemachine.go|o != Executed {|o == Outdated {
sessions-lost-in-snapshot|kv/statemachine.go|s.data, s.sessions = data, ss|_, s.data, s.sessions = ss, data, sessions{}
send-before-sync|sim/cluster.go|dirty = s.disk.Write(out) \|\| dirty|_ = s.disk.Write(out)'

out="$root/results/mutants.csv"
echo "bug,seeds_tried,found,first_failing_seed,rule" > "$out"
missed=0
while IFS= read -r line; do
  IFS=$'\x1f' read -r name file from to <<< "$(sed 's/\\|/\x1e/g; s/|/\x1f/g; s/\x1e/|/g' <<< "$line")"
  copy="$work/$name"
  mkdir "$copy"
  cp -r "$root"/{go.mod,go.sum,raft,kv,proto,transport,sim,chaos,cmd} "$copy"
  FROM="$from" TO="$to" perl -0pi -e 's/\Q$ENV{FROM}\E/$ENV{TO}/ or die "text not found\n"' "$copy/$file"
  found=$(cd "$copy" && go run ./cmd/simrun -seeds "$seeds" -stop-on-failure -summary 2>"$work/err") || true
  IFS=$'\t' read -r verdict tried seed rule <<< "$found"
  if [ "$verdict" = FAILED ]; then
    echo "$name,$tried,yes,$seed,$rule" >> "$out"
  elif [ "$verdict" != CLEAN ]; then
    echo "$name did not build or run" >&2; exit 2
  else
    echo "$name,$tried,no,," >> "$out"; missed=1
  fi
done <<< "$mutants"
cat "$out"
exit $missed
