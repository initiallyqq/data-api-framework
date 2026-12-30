#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
export GOWORK=off
unset GOCOVERDIR
out=build/quality

fast() {
  bash -n tools/ci/check.sh
  files=$(gofmt -l .)
  if [[ -n "$files" ]]; then
    printf 'gofmt required\n%s\n' "$files" >&2
    return 1
  fi
  go vet ./...
  go build ./...
  go list -json ./... | go run ./tools/ci/audit packages
}

modules() {
  tracked=$(git ls-files -- 'go.work' 'go.work.sum' '*/go.work' '*/go.work.sum')
  [[ -z "$tracked" ]] || { echo 'tracked workspace files are not allowed' >&2; return 1; }
  edits=$(go mod edit -json)
  if [[ $edits != *'"Replace": null'* ]]; then
    echo 'module replacements are not allowed' >&2
    return 1
  fi
  go mod tidy -diff
  go mod verify
}

scenarios() {
  mkdir -p "$out"
  for file in scenarios.txt coverage.out coverage.txt coverage-functions.txt test.sha256; do
    : > "$out/$file"
  done
  : "${DATA_API_E2E_DOLPHINDB_ADDRESS:?use an isolated test DolphinDB}"
  go test -timeout=20m -count=1 -json -covermode=atomic -coverpkg=./... \
    -coverprofile="$out/coverage.out" ./... |
    go run ./tools/ci/audit scenarios | tee "$out/scenarios.txt"
  go list -json ./... | go run ./tools/ci/audit coverage "$out/coverage.out" | tee "$out/coverage.txt"
  go tool cover -func="$out/coverage.out" > "$out/coverage-functions.txt"
  for file in scenarios.txt coverage.out coverage.txt coverage-functions.txt; do
    test -s "$out/$file"
  done
  sha256sum "$out"/{scenarios.txt,coverage.out,coverage.txt,coverage-functions.txt} > "$out/test.sha256"
  sha256sum -c "$out/test.sha256"
}

case "${1:-fast}" in
  fast) fast ;;
  modules) modules ;;
  lint) golangci-lint run ./... ;;
  scenarios) scenarios ;;
  *) echo 'usage: bash tools/ci/check.sh fast|modules|lint|scenarios' >&2; exit 2 ;;
esac
