#!/usr/bin/env bash
# gofmt + vet + race tests inside a Go container (WSL Docker), against
# throwaway Postgres and Redis containers. -race needs cgo, which the Windows
# toolchain here does not have. "verify.sh bench" runs the store benchmarks
# instead.
set -euo pipefail
cd "$(dirname "$0")/.."

net=throttle_verify
cleanup() { docker rm -f throttle_pg throttle_redis >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup
docker network inspect "$net" >/dev/null 2>&1 || docker network create "$net" >/dev/null

docker run -d --name throttle_pg --network "$net" \
  -e POSTGRES_PASSWORD=throttle --tmpfs /var/lib/postgresql \
  postgres:18.6-alpine >/dev/null
docker run -d --name throttle_redis --network "$net" redis:7 >/dev/null
for _ in $(seq 60); do
  docker exec throttle_pg pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1 && break
  sleep 0.5
done

modules=". redisstore"
[ -d redisstore ] || modules="."

docker run --rm --network "$net" \
  -v "$PWD:/src/throttle" \
  -v throttle_go_mod:/go/pkg/mod \
  -v throttle_go_build:/root/.cache/go-build \
  -w /src/throttle \
  -e CGO_ENABLED=1 -e GOFLAGS=-buildvcs=false \
  -e THROTTLE_PG_DSN='postgres://postgres:throttle@throttle_pg:5432/postgres?sslmode=disable' \
  -e THROTTLE_REDIS_ADDR='throttle_redis:6379' \
  -e MODULES="$modules" -e MODE="${1:-test}" \
  golang:1.27.2 \
  bash -c 'set -e; go version; test -z "$(gofmt -l .)"
    if [ "$MODE" = bench ]; then
      go test -run "^$" -bench . -benchtime 2s ./pgstore/
      cd redisstore && go test -run "^$" -bench . -benchtime 2s .
    else
      for m in $MODULES; do (cd "$m" && go vet ./... && go test -race -count=1 ./...); done
    fi'
