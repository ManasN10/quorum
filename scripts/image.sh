#!/bin/bash
# Builds Linux binaries on the host and puts them in one small image.
set -euo pipefail
cd "$(dirname "$0")/.."
arch=$(docker version -f '{{.Server.Arch}}')
mkdir -p deploy/build
export GOOS=linux GOARCH=$arch CGO_ENABLED=0
go build -trimpath -o deploy/build/quorumd ./cmd/quorumd
go build -trimpath -o deploy/build/toxiproxy github.com/Shopify/toxiproxy/v2/cmd/server
docker build -q -t quorum:local deploy
