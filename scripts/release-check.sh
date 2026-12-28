#!/bin/bash
# The last check before a release: a fresh clone must set up, verify and run
# the demo, numbers must match their sources, and nothing private may be in git.
set -euo pipefail
cd "$(dirname "$0")/.."
fail() { echo "RELEASE CHECK FAILED: $1" >&2; exit 1; }

[ -z "$(git status --porcelain)" ] || fail "there are uncommitted changes"
go run ./cmd/report -check || fail "numbers do not match results/"
tail -1 README.md | grep -q 'Cl[a]ude (An[t]hropic) via Cl[a]ude Code' || fail "the AI assistance note is not the last line of README.md"

secrets='AKIA[0-9A-Z]{16}|gh[pousr]_[A-Za-z0-9]{30,}|github_pat_|sk-[A-Za-z0-9_-]{20,}|-----BEGIN [A-Z ]*PRIVATE KEY|xox[abp]-'
if git log --all -p -G"$secrets" --format=%h -- . ':!scripts/release-check.sh' | grep -E "^\+.*($secrets)"; then fail "something that looks like a secret is in the history"; fi
if git log --all -p --format= -- . ':!scripts/release-check.sh' | grep -E '^\+.*(/home/[a-z]+/|/Users/[A-Za-z]+/)'; then fail "a personal path is in the history"; fi
[ "$(git log --all --format=%ae | sort -u | wc -l)" -eq 1 ] || fail "more than one author"

copy=$(mktemp -d)
trap 'rm -rf -- "${copy:?}"' EXIT
git clone -q . "$copy"
make -C "$copy" setup
make -C "$copy" verify
make -C "$copy" demo
make -C "$copy" down
echo "RELEASE CHECK PASSED at $(git rev-parse --short HEAD)"
