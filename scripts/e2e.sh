#!/usr/bin/env bash
# E2E proof vs the reference Node server: clone restless, build, run
# demo, run the Go e2e test against it.
set -euo pipefail
cd "$(dirname "$0")/.."
WORK="$(mktemp -d)"
trap 'kill ${DEMO_PID:-} 2>/dev/null || true; rm -rf "$WORK"' EXIT
git clone --depth 1 https://github.com/GeltraxGT/restless "$WORK/restless"
(cd "$WORK/restless" && npm ci && npm run build)
(cd "$WORK/restless" && npm run demo > "$WORK/demo.log" 2>&1) &
DEMO_PID=$!
for i in $(seq 1 50); do
  curl -sf http://127.0.0.1:4731/ >/dev/null && break || sleep 0.5
done
go test -tags e2e -run TestE2E -v -count=1 .
go run ./cmd/restless-demo
