#!/usr/bin/env bash
# gofmt + vet + race tests inside a Go container (WSL Docker). -race needs
# cgo, which the Windows toolchain here does not have.
set -euo pipefail
cd "$(dirname "$0")/.."

docker run --rm \
  -v "$PWD:/src/throttle" \
  -v throttle_go_mod:/go/pkg/mod \
  -v throttle_go_build:/root/.cache/go-build \
  -w /src/throttle \
  -e CGO_ENABLED=1 -e GOFLAGS=-buildvcs=false \
  golang:1.27.2 \
  bash -c 'go version && test -z "$(gofmt -l .)" && go vet ./... && go test -race -count=1 ./...'
