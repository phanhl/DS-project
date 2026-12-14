#!/usr/bin/env bash
# Exercise load failures without requiring a running cluster.
set -euo pipefail
cd "$(dirname "$0")/.."
bench="${BUILD_DIR:-$PWD/build}/kvbench"
out=$(mktemp -d)
trap 'rm -f "$out/load.csv"; rmdir "$out"' EXIT

expect_failure() {
    local expected="$1" result=0
    shift
    "$bench" load --clients 1 --lb invalid --out "$out/load.csv" "$@" || result=$?
    test "$result" = "$expected"
    test ! -e "$out/load.csv"
}

for duration in 0 -1 nan inf 1abc; do
    expect_failure 2 --seconds "$duration"
done
expect_failure 2 --reads 1.1
expect_failure 2 --mode full
expect_failure 1 --mode dynamic --seconds 0.01
expect_failure 1 --seconds 0.01
echo "Benchmark CLI checks passed"
